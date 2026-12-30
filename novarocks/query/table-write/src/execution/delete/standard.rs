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

//! Preparation and pure SQL authors for governed Iceberg DELETE.
//!
//! Distributed position-delete path:
//! 1. Resolve + load the iceberg table.
//! 2. Use the original DELETE path decision and choose the Iceberg write mode.
//! 3. Keep the full predicate for SQL analysis on every reference.
//! 4. Rewrite DELETE into a SELECT of `_file`, `_pos`, and partition source
//!    columns, then run it through the distributed `ICEBERG_DELETE_SINK`.
//! 5. The supervised write action consumes the completed plan and retains the
//!    exact session through publication, necessary finalization and actual exit.

use std::sync::Arc;

use crate::dml::error::DmlExecutionError;
use crate::kernel::DmlExecutionKernel;
use crate::planning::WriteBindings;
use crate::write_target::ConnectorWriteTargetBinding;
use arrow::datatypes::DataType;
use novarocks_catalog::query_materializer::QueryLocalTableOverlay;
use novarocks_catalog::resolver::{ResolvedTableTarget, resolve_existing_table_target};
use novarocks_query::preparation::write_sink::{
    admit_session_connector_write_target, dml_write_plan_input_for_admitted_target,
};
use novarocks_sql_parser::ast::{Expr, Query};

use super::PreparedPredicateDelete;
use novarocks_catalog_types::schema::ColumnDef;
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorRequestContext, ConnectorRowMutationIntent,
    ConnectorRowMutationStrategy,
};
use novarocks_connector_types::ConnectorWriteOperationId;
use novarocks_query::admitted_query_context::QueryExecutionContext;
use novarocks_sql::planning::dml::DmlWriteSinkMode;
use novarocks_sql::planning::query_execution::FrozenConnectorScanIdentity;
use novarocks_sql_parser::{SYNTHETIC, ast, build};

pub(super) fn resolve_target(
    state: &DmlExecutionKernel,
    stmt: &PreparedPredicateDelete,
    current_catalog: Option<&str>,
    current_database: &str,
) -> Result<(ResolvedTableTarget, String), novarocks_catalog::resolver::TargetResolutionError> {
    let (table_name, target_ref) = stmt
        .target
        .table_and_reference()
        .map_err(novarocks_catalog::resolver::TargetResolutionError::from)?;

    // Resolve only local catalog admission facts.
    let target =
        resolve_existing_table_target(state, table_name, current_catalog, current_database)?;
    if target.connector_name.as_str() != "iceberg" {
        return Err((format!(
            "phase 1 DELETE only supports iceberg backends, got `{}`",
            target.connector_name.as_str()
        ))
        .into());
    }
    Ok((target, target_ref.to_owned()))
}

pub(crate) async fn load_delete_target(
    protection: &dyn crate::protection::WriteProtection,
    target: &ResolvedTableTarget,
    planning_pin: ConnectorControlPlanningPin,
    connector_context: &ConnectorRequestContext,
) -> Result<ConnectorWriteTargetBinding, DmlExecutionError> {
    let target_binding = super::super::mutation_match_read::load_row_mutation_target(
        target,
        planning_pin,
        connector_context,
    )
    .await?;
    protection.check_admitted(
        target_binding.planning_pin(),
        target,
        crate::protection::WriteMutation::Delete,
        target_binding.metadata(),
        connector_context.clone(),
    )?;
    Ok(target_binding)
}

pub(super) async fn describe_predicate_delete(
    state: &crate::kernel::DmlExecutionKernel,
    execution: &novarocks_query::admitted_query_context::QueryExecutionContext,
    statement: &PreparedPredicateDelete,
    target: &ResolvedTableTarget,
    target_ref: &str,
    planning_pin: ConnectorControlPlanningPin,
    connector_context: &ConnectorRequestContext,
) -> Result<(Query, QueryLocalTableOverlay), DmlExecutionError> {
    let target_binding =
        load_delete_target(state.protection(), target, planning_pin, connector_context).await?;
    use super::super::target_policy::{self, Operation};
    let policies = target_policy::select(
        state,
        target,
        &target_binding,
        execution,
        connector_context,
        Operation::Delete,
    )
    .await?;
    if !statement.target.branch_is_explicit() {
        return Ok((
            super::absorption::predicate_query(target, statement.selection.as_deref().cloned())?,
            super::absorption::original_target_overlay(target, &target_binding)?
                .with_target_policies(policies),
        ));
    }
    let predicate = statement.selection.as_deref();
    let (_, mutation) = target_binding.prepare_row_mutation(
        target_ref,
        ConnectorWriteOperationId::from_bytes(uuid::Uuid::now_v7().into_bytes()),
        ConnectorRowMutationIntent::Delete,
        connector_context.clone(),
    )?;
    delete_write_mode(mutation.strategy())?;
    let mut query = delete_match_query(
        target,
        predicate,
        vec![build::item(
            build::number("1").map_err(|error| error.to_string())?,
            None,
        )],
        target_ref,
    )?;
    let from = super::super::mutation_match_read::mutation_match_select(&mut query)?;
    let isolate = matches!(from, ast::Relation::Aliased(_));
    let overlay = super::super::mutation_match_read::describe_mutation_match_read(
        target,
        from,
        isolate,
        &mutation,
        target_binding.metadata(),
        target_binding.planning_pin(),
    )?
    .with_mutation_target(&target.table, Some(target_ref.to_owned()))
    .with_target_policies(policies);
    Ok((query, overlay))
}

pub(super) async fn prepare_delete_statement_async(
    state: &DmlExecutionKernel,
    stmt: &PreparedPredicateDelete,
    target: &ResolvedTableTarget,
    target_ref: &str,
    target_binding: ConnectorWriteTargetBinding,
    execution: QueryExecutionContext,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    operation_id: ConnectorWriteOperationId,
    begin_receiving: Arc<crate::write_session::WriteBeginReceiving>,
) -> Result<super::PreparedDeleteWrite, crate::dml::error::DmlExecutionError> {
    let cpu = super::super::planning_cpu::WritePlanningCpu::new(state, &execution)?;
    let where_expr = stmt.selection.clone();
    // This connector author is pure over the frozen table metadata. It keeps
    // the original operation identity and signs strategy, base and routing.
    let (write_lease, mutation) = target_binding.prepare_row_mutation(
        target_ref,
        operation_id,
        ConnectorRowMutationIntent::Delete,
        connector_context.clone(),
    )?;
    let (deletion_vectors, sink_mode) = delete_write_mode(mutation.strategy())?;
    let write_session = super::begin_delete_write_session_async(
        state,
        target_binding.planning_pin(),
        &write_lease,
        crate::execution::iceberg_writer::connector_write_begin_request_on_base(
            target,
            target_ref,
            novarocks_connector_api::connector::ConnectorWriteIntent::RowDelta,
            delete_input_request(deletion_vectors)?,
            novarocks_connector_api::connector::ConnectorWriteAdmissionPurpose::OrdinaryDml,
            Some(mutation.base_version().clone()),
            novarocks_connector_api::connector::write_stack::ConnectorWriteSessionFlavor::RowMutation {
                admission: mutation.admission(),
            },
            connector_context.clone(),
        )?,
        begin_receiving.as_ref(),
    )
    .await?;
    // The original receiving already owns this session before any fallible
    // post-begin binding or query shaping can fail.
    let (columns, write_plan, table_bindings) = bind_delete_write(
        target,
        sink_mode,
        target_binding.planning_pin(),
        &write_session,
    )?;
    let source = target.clone();
    let reference = target_ref.to_owned();
    let mut delete_query = cpu
        .run("delete_source", move |_| {
            build_delete_position_sink_query(&source, where_expr.as_deref(), &columns, &reference)
                .map_err(crate::dml::error::DmlExecutionError::from)
        })
        .await?;
    let from = super::super::mutation_match_read::mutation_match_select(&mut delete_query)?;
    let isolate = matches!(from, ast::Relation::Aliased(_));
    let match_read = super::super::mutation_match_read::bind_mutation_match_read(
        target,
        from,
        isolate,
        &mutation,
        target_binding.metadata(),
        target_binding.planning_pin(),
    )?
    .with_mutation_target(
        &target.table,
        stmt.target
            .branch_is_explicit()
            .then(|| target_ref.to_owned()),
    )
    .with_target_policies(stmt.policies.clone());
    Ok(super::PreparedDeleteWrite {
        state: state.clone(),
        target: target.clone(),
        delete_query: Arc::new(delete_query),
        write_plan,
        table_bindings,
        match_read: Some(match_read),
        execution,
        connector_context: connector_context.clone(),
        write_session,
    })
}

fn delete_write_mode(
    strategy: ConnectorRowMutationStrategy,
) -> Result<(bool, DmlWriteSinkMode), String> {
    let deletion_vectors = match strategy {
        ConnectorRowMutationStrategy::DeletionVector => true,
        ConnectorRowMutationStrategy::PositionDelete => false,
        other => {
            return Err(format!(
                "DELETE cannot be served by row-mutation strategy {other:?}"
            ));
        }
    };
    let sink_mode = if deletion_vectors {
        DmlWriteSinkMode::DeletionVectors
    } else {
        DmlWriteSinkMode::PositionDeletes
    };
    Ok((deletion_vectors, sink_mode))
}

fn bind_delete_write(
    target: &ResolvedTableTarget,
    sink_mode: DmlWriteSinkMode,
    planning_pin: &novarocks_connector_api::connector::ConnectorControlPlanningPin,
    write_session: &crate::write_session::ConnectorWriteSession,
) -> Result<(Vec<ColumnDef>, super::DeleteWritePlan, Arc<WriteBindings>), String> {
    // A DELETE writes exactly one branch, so the session must have sealed
    // exactly one target and that target must carry the connector's row-mutation
    // routing facts. Both are proved here rather than assumed: a session that
    // sealed something else would otherwise plan a writer for a branch this
    // statement never admitted.
    let write_target = match write_session.targets() {
        [write_target] => write_target,
        targets => {
            return Err(format!(
                "DELETE requires exactly one sealed write target, session sealed {}",
                targets.len()
            ));
        }
    };
    let table_bindings = Arc::new(WriteBindings::try_new()?);
    let write_plan = match (
        write_target.position_materialization(),
        write_target.route(),
    ) {
        (Some(_), None) if sink_mode == DmlWriteSinkMode::DeletionVectors => {
            super::DeleteWritePlan::Materialized(planning_pin.clone())
        }
        (None, Some(_)) if sink_mode == DmlWriteSinkMode::PositionDeletes => {
            let target_binding = admit_session_connector_write_target(
                table_bindings.as_ref(),
                FrozenConnectorScanIdentity::new(
                    target.catalog.clone(),
                    target.namespace.clone(),
                    target.table.clone(),
                ),
                write_target,
                planning_pin.clone(),
            )?;
            super::DeleteWritePlan::Direct(dml_write_plan_input_for_admitted_target(
                table_bindings.as_ref(),
                target_binding,
                sink_mode,
                novarocks_sql::planning::dml::ConnectorWriteInputBinding::RootOutputByOrdinal,
            )?)
        }
        _ => {
            return Err(format!(
                "DELETE write target {} differs from its signed position strategy",
                write_target.ordinal().get()
            ));
        }
    };
    let raw_input = write_target
        .position_materialization()
        .map_or_else(|| write_target.input(), |group| group.raw_input());
    Ok((write_input_columns(raw_input), write_plan, table_bindings))
}

pub(super) const fn delete_change_stream_kind() -> novarocks_sql::planning::dml::DmlChangeStreamKind
{
    novarocks_sql::planning::dml::DmlChangeStreamKind::Delete {
        position_input: [0, 1, 2, 3],
    }
}

fn build_delete_position_sink_query(
    target: &ResolvedTableTarget,
    where_clause: Option<&Expr>,
    sink_columns: &[ColumnDef],
    target_ref: &str,
) -> Result<Query, String> {
    let query = delete_position_sink_query_ast(target, where_clause, sink_columns, target_ref)?;
    Ok(query)
}

fn delete_position_sink_query_ast(
    target: &ResolvedTableTarget,
    where_clause: Option<&Expr>,
    sink_columns: &[ColumnDef],
    target_ref: &str,
) -> Result<Query, String> {
    let projection = sink_columns
        .iter()
        .map(|column| build::item(build::identifier(build::ident(&column.name, true)), None))
        .collect();
    delete_match_query(target, where_clause, projection, target_ref)
}

fn delete_match_query(
    target: &ResolvedTableTarget,
    where_clause: Option<&Expr>,
    projection: Vec<ast::SelectItem>,
    target_ref: &str,
) -> Result<Query, String> {
    let name = build::object_name(
        [&target.catalog, &target.namespace, &target.table]
            .into_iter()
            .map(|part| build::ident(part, true))
            .collect(),
    )
    .map_err(|error| format!("internal DELETE query construction failed: {error}"))?;
    let version = (target_ref != "main").then(|| ast::QueryPeriod {
        range_type: ast::QueryPeriodRangeType::Version,
        start: None,
        end: Some(ast::AstBox::new(build::string(target_ref))),
        span: SYNTHETIC,
    });
    // A user subquery can read the same table from another reference.
    // Only the generated target may use the signed mutation scan.
    struct HasSubquery(bool);
    impl ast::Visit for HasSubquery {
        fn visit_query(&mut self, _: &Query) {
            self.0 = true;
        }
    }
    let mut subquery = HasSubquery(false);
    if let Some(predicate) = where_clause {
        ast::Visit::visit_expr(&mut subquery, predicate);
    }
    let table = build::table(name, version, None);
    let target = if subquery.0 {
        build::alias(table, build::ident(&target.table, true), None)
    } else {
        table
    };
    let select = build::select(projection, Some(target), where_clause.cloned(), None)
        .map_err(|error| format!("internal DELETE query construction failed: {error}"))?;
    Ok(build::query(ast::SetExpr::Select(
        novarocks_sql_parser::ast::AstBox::new(select),
    )))
}

/// The delete-shaped input this statement asks the session to admit.
///
/// The identity columns are the engine's own row-position projection; the
/// Iceberg Connector derives the frozen partition-source fields from the exact
/// admitted metadata, so SQL never reconstructs them.
fn delete_input_request(
    deletion_vectors: bool,
) -> Result<novarocks_connector_api::connector::ConnectorWriteInputRequest, String> {
    use novarocks_connector_api::connector::ConnectorWriteInputRequest;
    use novarocks_connector_types::ConnectorWriteFieldRequest;

    let identity_fields = vec![
        ConnectorWriteFieldRequest::try_new_typed(
            arrow::datatypes::Field::new(
                novarocks_sql::planning::dml::ICEBERG_FILE_PATH_COLUMN,
                DataType::Utf8,
                false,
            ),
            novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, false),
        )
        .map_err(|error| error.to_string())?,
        ConnectorWriteFieldRequest::try_new_typed(
            arrow::datatypes::Field::new(
                novarocks_sql::planning::dml::ICEBERG_ROW_POSITION_COLUMN,
                DataType::Int64,
                false,
            ),
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        )
        .map_err(|error| error.to_string())?,
    ];
    Ok(if deletion_vectors {
        ConnectorWriteInputRequest::DeletionVector {
            identity_fields,
            partition_source_fields: Vec::new(),
        }
    } else {
        ConnectorWriteInputRequest::PositionDelete {
            identity_fields,
            partition_source_fields: Vec::new(),
        }
    })
}

fn write_input_columns(
    input: &novarocks_connector_types::ConnectorWriteInputShape,
) -> Vec<ColumnDef> {
    input
        .fields()
        .into_iter()
        .map(|binding| ColumnDef {
            name: binding.field().name().to_string(),
            data_type: binding.field().data_type().clone(),
            nullable: binding.field().is_nullable(),
            write_default: None,
            logical_type: None,
        })
        .collect()
}

#[cfg(test)]
mod tests;
