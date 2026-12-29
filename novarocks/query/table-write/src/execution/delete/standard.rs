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
//! 3. Keep the original match predicate. Explicit branches retain their existing
//!    WHERE validation.
//! 4. Rewrite DELETE into a SELECT of `_file`, `_pos`, and partition source
//!    columns, then run it through the distributed `ICEBERG_DELETE_SINK`.
//! 5. The supervised write action consumes the completed plan and retains the
//!    exact session through publication, necessary finalization and actual exit.

use std::sync::Arc;

use crate::dml::error::DmlExecutionError;
use crate::kernel::DmlExecutionKernel;
use crate::planning::WriteBindings;
use crate::write_target::ConnectorWriteTargetBinding;
use arrow::datatypes::{DataType, TimeUnit};
use chrono::NaiveDateTime;
use novarocks_catalog::query_materializer::QueryLocalTableOverlay;
use novarocks_catalog::resolver::{ResolvedTableTarget, resolve_existing_table_target};
use novarocks_query::preparation::write_sink::{
    admit_session_connector_write_target, dml_write_plan_input_for_admitted_target,
};
use novarocks_sql_parser::ast::{Expr, FunctionCall, LiteralKind, Predicate, Query, UnaryOperator};

use super::PreparedPredicateDelete;
use novarocks_catalog_types::schema::{ColumnDef, SqlType};
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorRequestContext, ConnectorRowMutationIntent,
    ConnectorRowMutationStrategy,
};
use novarocks_connector_types::ConnectorWriteOperationId;
use novarocks_query::admitted_query_context::QueryExecutionContext;
use novarocks_scalar_types::TemporalType;
use novarocks_sql::compiler::SqlPreparedParameters;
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
    parameters: &SqlPreparedParameters,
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
    if let Some(predicate) = predicate {
        validate_bound_where(
            predicate,
            &target_binding.dml_target_columns()?,
            Some(parameters),
        )?;
    }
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
    let overlay = super::super::mutation_match_read::describe_mutation_match_read(
        target,
        from,
        false,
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
    if stmt.target.branch_is_explicit()
        && let Some(predicate) = where_expr.clone()
    {
        let columns = target_binding.dml_target_columns()?;
        let parameters = execution.prepared_parameters().cloned();
        cpu.run("delete_predicate", move |_| {
            validate_bound_where(&predicate, &columns, parameters.as_deref())
        })
        .await?;
    }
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
    let match_read = super::super::mutation_match_read::bind_mutation_match_read(
        target,
        from,
        false,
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
    let select = build::select(
        projection,
        Some(build::table(name, version, None)),
        where_clause.cloned(),
        None,
    )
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
fn validate_where(
    expr: &Expr,
    columns: &[ColumnDef],
) -> Result<(), crate::dml::error::DmlExecutionError> {
    validate_bound_where(expr, columns, None)
}

/// Check that a DELETE `WHERE` clause is inside the subset this engine supports.
///
/// Nothing is produced: the distributed SELECT planner owns the actual filtering
/// from here on. This exists only to reject an unsupported clause before the
/// statement reaches any external side effect.
///
/// Phase 1 supports the following node shapes; everything else is rejected
/// with an explicit error pointing at the unsupported construct so the caller
/// can rewrite the WHERE clause.
fn validate_bound_where(
    expr: &Expr,
    columns: &[ColumnDef],
    parameters: Option<&SqlPreparedParameters>,
) -> Result<(), crate::dml::error::DmlExecutionError> {
    struct QueryOccurrence(bool);
    impl ast::Visit for QueryOccurrence {
        fn visit_query(&mut self, _: &Query) {
            self.0 = true;
        }

        fn visit_expr(&mut self, expr: &Expr) {
            if !self.0 {
                ast::walk_expr(self, expr);
            }
        }
    }

    // Reject unsupported query occurrences before a scalar shortcut or literal
    // validator can hide the capability refusal at a nested expression site.
    let mut queries = QueryOccurrence(false);
    ast::Visit::visit_expr(&mut queries, expr);
    if queries.0 {
        return Err(crate::dml::error::DmlExecutionError::Compilation(
            novarocks_failure_types::SharedFailureCause::new(
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::Unsupported,
                    "subqueries are unsupported in DELETE predicates",
                ),
            ),
        ));
    }
    validate_where_predicate(expr, columns, parameters)
}

#[recursive::recursive]
fn validate_where_predicate(
    expr: &Expr,
    columns: &[ColumnDef],
    parameters: Option<&SqlPreparedParameters>,
) -> Result<(), crate::dml::error::DmlExecutionError> {
    match expr {
        Expr::Logical(logical) => {
            for term in &logical.terms {
                validate_where_predicate(term, columns, parameters)?;
            }
            Ok(())
        }
        Expr::Predicated(expression) => match &expression.predicate {
            Predicate::Comparison(comparison) => {
                // Detect scalar_fn(col) <op> literal pattern first.
                // Function-call predicates cannot be pushed into Iceberg column
                // statistics (the function obscures the underlying column value),
                // so we return AlwaysTrue here to scan all files and leave
                // correctness to the per-row evaluator in evaluate_where_at_row.
                if extract_scalar_fn_comparison(&expression.value, &comparison.right, parameters)
                    .is_some()
                {
                    return Ok(());
                }
                let (col_name, value_expr, flipped) =
                    extract_comparison(&expression.value, &comparison.right)?;
                let column = if flipped {
                    &comparison.right
                } else {
                    &expression.value
                };
                validate_value_for_column(value_expr, columns, &col_name, column.span(), parameters)
            }
            Predicate::In(predicate) => {
                let Expr::InList(list) = &predicate.value_list else {
                    return Err("phase 1 DELETE WHERE IN requires a literal value list".into());
                };
                if list.values.is_empty() {
                    return Err("phase 1 DELETE WHERE IN requires a nonempty value list".into());
                }
                let col_name = expr_to_column_name(&expression.value)?;
                for literal in &list.values {
                    validate_value_for_column(
                        literal,
                        columns,
                        &col_name,
                        expression.value.span(),
                        parameters,
                    )?;
                }
                Ok(())
            }
            Predicate::IsNull(_) => expr_to_column_name(&expression.value)
                .map(|_| ())
                .map_err(Into::into),
            other => {
                Err(format!("phase 1 DELETE WHERE does not support predicate `{other:?}`").into())
            }
        },
        other => Err(format!(
            "phase 1 DELETE WHERE supports comparison / IN / IS NULL / AND / OR \
             over primitive columns; rewrite this clause and retry. Unsupported: {other:?}"
        )
        .into()),
    }
}

/// One side of a comparison must be a column reference and the other a literal.
/// Returns `(column_name, literal_expr, flipped)` where `flipped = true`
/// indicates the original was `<literal> <op> <column>`.
fn extract_comparison<'a>(
    left: &'a Expr,
    right: &'a Expr,
) -> Result<(String, &'a Expr, bool), String> {
    if let Ok(name) = expr_to_column_name(left) {
        return Ok((name, right, false));
    }
    if let Ok(name) = expr_to_column_name(right) {
        return Ok((name, left, true));
    }
    Err(
        "phase 1 DELETE WHERE comparison must have exactly one side that is a \
         column reference (the other must be a literal)"
            .to_string(),
    )
}

/// Attempt to detect a `scalar_fn(col_ref) <op> literal` pattern.
///
/// Returns `Some((fn_name, col_name, literal_expr, flipped))` when:
///   - One side is a single-argument function call whose sole argument is a
///     column reference.
///   - The other side is a value literal.
///   - The function name is in the supported deterministic string-function set.
///
/// `flipped = true` means the original was `literal <op> fn(col)`.
fn extract_scalar_fn_comparison<'a>(
    left: &'a Expr,
    right: &'a Expr,
    parameters: Option<&SqlPreparedParameters>,
) -> Option<(String, String, &'a Expr, bool)> {
    if let Some((fn_name, col_name)) = expr_as_supported_scalar_fn_on_col(left)
        && is_supported_value(right, parameters)
    {
        return Some((fn_name, col_name, right, false));
    }
    if let Some((fn_name, col_name)) = expr_as_supported_scalar_fn_on_col(right)
        && is_supported_value(left, parameters)
    {
        return Some((fn_name, col_name, left, true));
    }
    None
}

/// Return `(fn_name_lowercase, col_name_lowercase)` when `expr` is a
/// single-argument function call over a bare column reference and the function
/// name is in the deterministic set we support for row-level evaluation.
fn expr_as_supported_scalar_fn_on_col(expr: &Expr) -> Option<(String, String)> {
    let Expr::FunctionCall(func) = expr else {
        return None;
    };
    let name = func
        .name
        .parts
        .iter()
        .map(|ident| ident.value.as_str())
        .collect::<Vec<_>>()
        .join(".")
        .to_ascii_lowercase();
    if !is_supported_scalar_fn(&name) {
        return None;
    }
    let args = function_expr_args(func)?;
    if args.len() != 1 {
        return None;
    }
    let col_name = expr_to_column_name(args[0]).ok()?;
    Some((name, col_name))
}

fn function_expr_args(func: &FunctionCall) -> Option<Vec<&Expr>> {
    (!func.distinct
        && func.order_by.is_none()
        && func.filter.is_none()
        && func.window.is_none()
        && func.processing_mode.is_none()
        && func
            .arguments
            .iter()
            .all(|argument| argument.name.is_none()))
    .then(|| {
        func.arguments
            .iter()
            .map(|argument| &argument.value)
            .collect()
    })
}

/// The set of deterministic, single-argument scalar functions that the phase-1
/// DELETE evaluator can apply per-row.  These functions cannot be pushed into
/// Iceberg column statistics (the predicate is treated as AlwaysTrue for file
/// skipping), but they are applied during the row-level filter pass.
fn is_supported_scalar_fn(name: &str) -> bool {
    matches!(
        name,
        "lower" | "upper" | "trim" | "ltrim" | "rtrim" | "length" | "char_length"
    )
}

/// The positional binding has already proved that a supplied value is independent
/// of DELETE's input rows. The original SQL planner checks its expression type.
fn is_admitted_parameter(expr: &Expr, parameters: Option<&SqlPreparedParameters>) -> bool {
    let Expr::Parameter(place) = expr else {
        return false;
    };
    parameters.is_some_and(|parameters| {
        if parameters.is_description() {
            parameters.ordinal(place.span).is_some()
        } else {
            parameters.argument_at(place.span).is_some()
        }
    })
}

fn is_supported_value(expr: &Expr, parameters: Option<&SqlPreparedParameters>) -> bool {
    match expr {
        Expr::Literal(_) => true,
        Expr::Parameter(_) => is_admitted_parameter(expr, parameters),
        Expr::Unary(unary) if unary.operator == UnaryOperator::Minus => {
            matches!(unary.expression.as_ref(), Expr::Literal(_))
        }
        _ => false,
    }
}

fn expr_to_column_name(expr: &Expr) -> Result<String, String> {
    match novarocks_sql_parser::ast::identifier_chain_observed(expr, |_| Ok::<(), String>(()))? {
        Some(chain) => Ok(chain.last().value.to_lowercase()),
        None => Err(format!(
            "phase 1 DELETE WHERE expected a column identifier here, got {expr:?}"
        )),
    }
}

/// Check that `expr` is a literal this engine can interpret as `column_name`'s
/// type.
///
/// The value itself is not retained: the caller only needs to know whether the
/// clause is inside the supported subset. Actual filtering belongs to the
/// distributed SELECT planner.
fn validate_value_for_column(
    expr: &Expr,
    columns: &[ColumnDef],
    column_name: &str,
    column_span: novarocks_sql_parser::Span,
    parameters: Option<&SqlPreparedParameters>,
) -> Result<(), crate::dml::error::DmlExecutionError> {
    let column = columns
        .iter()
        .find(|column| column.name.eq_ignore_ascii_case(column_name))
        .ok_or_else(|| {
            let message = format!("column `{column_name}` not found in iceberg table schema");
            if parameters.is_some_and(SqlPreparedParameters::is_description) {
                DmlExecutionError::Analyze(
                    novarocks_sql::analyze_error::AnalyzeError::unknown_column(
                        message,
                        column_span,
                    ),
                )
            } else {
                message.into()
            }
        })?;
    let column_type = match &column.data_type {
        nested @ (DataType::Struct(_)
        | DataType::List(_)
        | DataType::LargeList(_)
        | DataType::Map(_, _)) => {
            return Err(format!(
                "phase 1 DELETE WHERE only supports primitive columns; column `{column_name}` is {nested:?}"
            ).into());
        }
        other => other,
    };
    if is_admitted_parameter(expr, parameters) {
        return match column_type {
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Utf8
            | DataType::Utf8View
            | DataType::LargeUtf8
            | DataType::Boolean
            | DataType::Timestamp(TimeUnit::Microsecond, _) => Ok(()),
            other => Err(format!(
                "phase 1 DELETE WHERE primitive type {other:?} not yet supported (column `{column_name}`)"
            )
            .into()),
        };
    }
    let lit_value = match expr {
        Expr::Literal(literal) => literal,
        Expr::Unary(unary) if unary.operator == UnaryOperator::Minus => {
            match unary.expression.as_ref() {
                Expr::Literal(literal) => literal,
                other => {
                    return Err(format!(
                        "phase 1 DELETE WHERE expects a literal value, got -{other:?}"
                    )
                    .into());
                }
            }
        }
        other => {
            return Err(
                format!("phase 1 DELETE WHERE expects a literal value, got {other:?}").into(),
            );
        }
    };
    let negate = matches!(
        expr,
        Expr::Unary(unary) if unary.operator == UnaryOperator::Minus
    );
    if !negate
        && matches!(
            column.logical_type,
            Some(SqlType::Temporal(
                TemporalType::Timestamp(_) | TemporalType::TimestampWithTimeZone(_)
            ))
        )
        && let LiteralKind::Generic(value) = &lit_value.kind
        && value.type_name.eq_ignore_ascii_case("TIMESTAMP")
    {
        return novarocks_functions::temporal_value::parse_timestamp_literal(&value.value)
            .map(|_| ())
            .map_err(|error| {
                crate::dml::error::DmlExecutionError::Analyze(
                    novarocks_sql::analyze_error::AnalyzeError::invalid_literal(
                        error.to_string(),
                        lit_value.span,
                    ),
                )
            });
    }
    let lit_str = match &lit_value.kind {
        LiteralKind::Decimal(s) | LiteralKind::String(s) => s.clone(),
        LiteralKind::Long { parsed_value, .. } => parsed_value.to_string(),
        LiteralKind::Double(value) => format!("{:?}", value.get()),
        LiteralKind::Boolean(b) => b.to_string(),
        LiteralKind::Generic(literal)
            if !negate
                && literal.type_name.eq_ignore_ascii_case("TIMESTAMP")
                && matches!(
                    column_type,
                    DataType::Timestamp(TimeUnit::Microsecond, None)
                ) =>
        {
            // SQL planning evaluates the original TIMESTAMP literal and owns
            // its type, precision and conversion failures.
            return Ok(());
        }
        LiteralKind::Null => {
            return Err(format!(
                "phase 1 DELETE WHERE does not support NULL literals; use IS NULL/IS NOT NULL instead \
                 (column `{column_name}`)"
            ).into());
        }
        other => {
            return Err(format!(
                "phase 1 DELETE WHERE literal value `{other:?}` is not yet supported"
            )
            .into());
        }
    };
    let owned;
    let lit_str = if negate {
        owned = format!("-{lit_str}");
        owned.as_str()
    } else {
        lit_str.as_str()
    };
    match column_type {
        DataType::Int8 => lit_str.parse::<i8>().map(|_| ()).map_err(|e| {
            format!("parse TINYINT literal `{lit_str}` for column `{column_name}`: {e}")
        }),
        DataType::Int16 => lit_str.parse::<i16>().map(|_| ()).map_err(|e| {
            format!("parse SMALLINT literal `{lit_str}` for column `{column_name}`: {e}")
        }),
        DataType::Int32 => lit_str
            .parse::<i32>()
            .map(|_| ())
            .map_err(|e| format!("parse INT literal `{lit_str}` for column `{column_name}`: {e}")),
        DataType::Int64 => lit_str
            .parse::<i64>()
            .map(|_| ())
            .map_err(|e| format!("parse LONG literal `{lit_str}` for column `{column_name}`: {e}")),
        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => Ok(()),
        DataType::Boolean => lit_str
            .parse::<bool>()
            .map(|_| ())
            .map_err(|e| format!("parse BOOL literal `{lit_str}` for column `{column_name}`: {e}")),
        DataType::Timestamp(TimeUnit::Microsecond, zone) => {
            // SQL DATETIME literals arrive as 'YYYY-MM-DD HH:MM:SS[.ffffff]'.
            // Try sub-second precision first, then whole-second form.
            let label = if zone.is_some() {
                "TIMESTAMPTZ"
            } else {
                "DATETIME"
            };
            NaiveDateTime::parse_from_str(lit_str, "%Y-%m-%d %H:%M:%S%.f")
                .or_else(|_| NaiveDateTime::parse_from_str(lit_str, "%Y-%m-%d %H:%M:%S"))
                .map(|_| ())
                .map_err(|e| {
                    format!("parse {label} literal `{lit_str}` for column `{column_name}`: {e}")
                })
        }
        other => Err(format!(
            "phase 1 DELETE WHERE primitive type {other:?} not yet supported (column `{column_name}`)"
        )),
    }
    .map_err(Into::into)
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::DataType;
    use novarocks_sql_parser::Span;
    use novarocks_sql_parser::ast::{self, Expr, Literal, LiteralKind};

    fn column(name: &str, data_type: DataType) -> novarocks_catalog_types::schema::ColumnDef {
        novarocks_catalog_types::schema::ColumnDef {
            name: name.to_string(),
            data_type,
            nullable: false,
            write_default: None,
            logical_type: None,
        }
    }

    fn where_expr(sql: &str) -> Expr {
        let source = format!("DELETE FROM orders WHERE {sql}");
        let novarocks_sql_parser::ast::TrinoStatement::Delete(delete) =
            novarocks_sql_parser::parser::parse_statement(&source).unwrap()
        else {
            panic!("expected DELETE");
        };
        delete.predicate.expect("WHERE clause")
    }

    /// Variant columns reach row DML as LargeBinary, which is what keeps them
    /// distinguishable from a genuine string column.
    fn columns_with_variant() -> Vec<novarocks_catalog_types::schema::ColumnDef> {
        vec![
            column("id", DataType::Int32),
            column("v", DataType::LargeBinary),
        ]
    }

    #[test]
    fn deep_delete_predicates_validate_every_level_on_a_small_stack() {
        const DEPTH: usize = 5_000;
        #[expect(
            clippy::disallowed_methods,
            reason = "The depth test joins its worker with the specified stack size."
        )]
        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                // Alternating connectives keep one nested level per repetition.
                let nested = |leaf: &str| {
                    let open = "(id = 1 OR (id = 2 AND ".repeat(DEPTH / 2);
                    format!("{open}{leaf}{}", "))".repeat(DEPTH / 2))
                };
                let columns = columns_with_variant();
                let valid = where_expr(&nested("id = 3"));
                super::validate_bound_where(&valid, &columns, None).unwrap();
                let unknown = where_expr(&nested("missing = 3"));
                assert!(super::validate_bound_where(&unknown, &columns, None).is_err());
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn prepared_statement_delete_accepts_only_original_bound_value_positions() {
        use novarocks_sql_parser::{ast::TrinoStatement, parser::parse_statement};

        let target = parse_statement("DELETE FROM orders WHERE n IN (?, 2)").unwrap();
        let using = "EXECUTE d USING CAST(1 AS INTEGER)";
        let TrinoStatement::Execute(execute) = parse_statement(using).unwrap() else {
            panic!("expected EXECUTE");
        };
        let binding = super::SqlPreparedParameters::bind(
            &target,
            execute.parameters.into_inner(),
            using.into(),
        )
        .unwrap();
        let TrinoStatement::Delete(delete) = target else {
            panic!("expected DELETE");
        };
        let predicate = delete.predicate.unwrap();
        let columns = [column("n", DataType::Int32)];
        super::validate_bound_where(&predicate, &columns, Some(&binding)).unwrap();
        assert!(super::validate_bound_where(&predicate, &columns, None).is_err());
        assert!(
            super::validate_bound_where(&where_expr("n = ?"), &columns, Some(&binding)).is_err()
        );
    }

    #[test]
    fn explicit_branch_delete_admits_original_text_literals_and_parameters_on_views() {
        use novarocks_sql_parser::{ast::TrinoStatement, parser::parse_statement};

        let TrinoStatement::Delete(literal) =
            parse_statement("DELETE FROM orders @dev WHERE label IN ('東京', 'Z')").unwrap()
        else {
            panic!("expected DELETE");
        };
        let literal = literal.predicate.unwrap();
        let target = parse_statement("DELETE FROM orders @dev WHERE label = ?").unwrap();
        let using = "EXECUTE d USING '東京'";
        let TrinoStatement::Execute(execute) = parse_statement(using).unwrap() else {
            panic!("expected EXECUTE");
        };
        let binding = super::SqlPreparedParameters::bind(
            &target,
            execute.parameters.into_inner(),
            using.into(),
        )
        .unwrap();
        let description = super::SqlPreparedParameters::describe(&target);
        let TrinoStatement::Delete(parameter) = target else {
            panic!("expected DELETE");
        };
        let parameter = parameter.predicate.unwrap();
        let null_literal = where_expr("label = NULL");
        for ty in [DataType::Utf8, DataType::Utf8View, DataType::LargeUtf8] {
            let columns = [column("label", ty)];
            super::validate_where(&literal, &columns).unwrap();
            for parameters in [&binding, &description] {
                super::validate_bound_where(&parameter, &columns, Some(parameters)).unwrap();
            }
            assert!(super::validate_bound_where(&parameter, &columns, None).is_err());
            assert!(super::validate_where(&null_literal, &columns).is_err());
        }
        for ty in [
            DataType::Binary,
            DataType::BinaryView,
            DataType::LargeBinary,
        ] {
            let columns = [column("label", ty)];
            assert!(super::validate_where(&literal, &columns).is_err());
            for parameters in [&binding, &description] {
                assert!(
                    super::validate_bound_where(&parameter, &columns, Some(parameters)).is_err()
                );
            }
        }
    }

    #[test]
    fn delete_description_admits_original_markers_and_keeps_predicate_refusals() {
        use novarocks_sql_parser::{ast::TrinoStatement, parser::parse_statement};

        let target = parse_statement("DELETE FROM orders WHERE n IN (?, 2)").unwrap();
        let declaration = super::SqlPreparedParameters::describe(&target);
        let TrinoStatement::Delete(delete) = target else {
            panic!("expected DELETE");
        };
        let predicate = delete.predicate.unwrap();
        let columns = [column("n", DataType::Int32)];
        super::validate_bound_where(&predicate, &columns, Some(&declaration)).unwrap();
        assert!(
            super::validate_bound_where(&where_expr("n = ?"), &columns, Some(&declaration),)
                .is_err()
        );
        let error = super::validate_bound_where(&predicate, &[], Some(&declaration)).unwrap_err();
        assert!(matches!(error, super::DmlExecutionError::Analyze(_)));
        let nested_literal = [column(
            "n",
            DataType::List(std::sync::Arc::new(arrow::datatypes::Field::new(
                "item",
                DataType::Int32,
                true,
            ))),
        )];
        assert!(
            super::validate_bound_where(&predicate, &nested_literal, Some(&declaration),).is_err()
        );
    }

    #[test]
    fn delete_predicates_keep_advanced_and_malformed_in_shapes_unsupported() {
        let columns = [column("n", DataType::Int32)];
        for source in [
            "n IS NOT DISTINCT FROM 1",
            "n BETWEEN 1 AND 2",
            "n IS TRUE",
            "n LIKE '1%'",
        ] {
            let error = super::validate_where(&where_expr(source), &columns).unwrap_err();
            let crate::dml::error::DmlExecutionError::Engine(error) = error else {
                panic!("unsupported predicate error");
            };
            assert!(
                error.contains("does not support predicate"),
                "{source}: {error}"
            );
        }
        let mut predicate = where_expr("n IN (1, 2)");
        let Expr::Predicated(expression) = &mut predicate else {
            panic!("IN predicate");
        };
        let novarocks_sql_parser::ast::Predicate::In(in_predicate) = &mut expression.predicate
        else {
            panic!("IN payload");
        };
        let bare_list = in_predicate.value_list.clone();
        assert!(super::validate_where(&bare_list, &columns).is_err());
        let Expr::InList(list) = &mut in_predicate.value_list else {
            panic!("IN list");
        };
        list.values.clear();
        assert!(super::validate_where(&predicate, &columns).is_err());
        let Expr::Predicated(expression) = &mut predicate else {
            unreachable!();
        };
        let novarocks_sql_parser::ast::Predicate::In(in_predicate) = &mut expression.predicate
        else {
            unreachable!();
        };
        in_predicate.value_list = novarocks_sql_parser::build::string("not a value list");
        assert!(super::validate_where(&predicate, &columns).is_err());
    }

    #[test]
    fn delete_logical_validation_reports_the_first_original_term() {
        let columns = [column("n", DataType::Int8)];
        for (predicate, first) in [
            ("n = 128 AND n = 129 AND n = 130", 128),
            ("n = 130 OR n = 129 OR n = 128", 130),
            ("n = 1 AND (n = 129 OR n = 130)", 129),
        ] {
            let error = super::validate_where(&where_expr(predicate), &columns).unwrap_err();
            let crate::dml::error::DmlExecutionError::Engine(error) = error else {
                panic!("original literal validation error");
            };
            assert!(error.contains(&format!("literal `{first}`")), "{error}");
        }
    }

    #[test]
    fn delete_validate_preserves_declared_scalar_integer_literal_domains() {
        for (data_type, minimum, maximum, below, above) in [
            (DataType::Int8, -128, 127, -129, 128),
            (DataType::Int16, -32768, 32767, -32769, 32768),
        ] {
            let columns = [column("n", data_type)];
            for literal in [minimum, maximum] {
                super::validate_where(&where_expr(&format!("n = {literal}")), &columns)
                    .expect("declared-domain literal is supported");
            }
            for literal in [below, above] {
                let error = super::validate_where(&where_expr(&format!("n = {literal}")), &columns)
                    .expect_err("the restricted DELETE surface retains exact-domain parsing");
                let crate::dml::error::DmlExecutionError::Engine(error) = error else {
                    panic!("expected the original literal validation error");
                };
                assert!(error.contains(&format!("literal `{literal}`")), "{error}");
                assert!(error.contains("fit in target type"), "{error}");
            }
        }
    }

    fn columns_with_timestamp() -> Vec<novarocks_catalog_types::schema::ColumnDef> {
        vec![
            column("id", DataType::Int32),
            column(
                "ts",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None),
            ),
        ]
    }

    #[test]
    fn delete_accepts_typed_timestamp_literals_using_the_column_declaration() {
        use novarocks_catalog_types::schema::SqlType;
        use novarocks_scalar_types::{TemporalPrecision, TemporalType};

        let precision = TemporalPrecision::NANOSECONDS;
        for (declaration, value) in [
            (
                TemporalType::Timestamp(precision),
                "2020-01-01 00:00:00.012345678",
            ),
            (
                TemporalType::TimestampWithTimeZone(precision),
                "2020-01-01 08:00:00.012345678 Asia/Shanghai",
            ),
        ] {
            let mut target = column("ts", declaration.carrier());
            let predicate = where_expr(&format!("ts = TIMESTAMP '{value}'"));
            assert!(super::validate_where(&predicate, std::slice::from_ref(&target)).is_err());
            target.logical_type = Some(SqlType::Temporal(declaration));
            super::validate_where(&predicate, std::slice::from_ref(&target)).unwrap();
            let invalid = where_expr("ts = TIMESTAMP '2020-02-31 00:00:00.000000000'");
            assert!(matches!(
                super::validate_where(&invalid, &[target]),
                Err(crate::dml::error::DmlExecutionError::Analyze(_))
            ));
        }
    }

    #[test]
    fn delete_validate_rejects_a_direct_comparison_against_a_variant_column() {
        // Without the write-target type a variant column would look like a
        // string here and the comparison would be wrongly accepted.
        let where_clause = where_expr("v = 'x'");
        let error = super::validate_where(&where_clause, &columns_with_variant())
            .expect_err("a bare variant comparison is not supported");
        let crate::dml::error::DmlExecutionError::Engine(error) = error else {
            panic!("expected the original variant validation error");
        };
        assert!(error.contains("LargeBinary"), "{error}");
    }

    #[test]
    fn delete_subquery_refusal_preserves_unsupported_source_before_completion() {
        for predicate in [
            "id IN (SELECT 1 FROM system.information_schema.tables)",
            "id = 1 AND (id IN (SELECT 1 FROM system.information_schema.tables))",
            "EXISTS (SELECT 1 FROM system.information_schema.tables)",
            "id = (SELECT 1 FROM system.information_schema.tables)",
            "(SELECT 1 FROM system.information_schema.tables) IS NULL",
            "coalesce((SELECT 1 FROM system.information_schema.tables), 1) = 1",
            "id IN (1, (SELECT 1 FROM system.information_schema.tables))",
        ] {
            let error = super::validate_where(&where_expr(predicate), &columns_with_variant())
                .expect_err("the restricted DELETE path does not support subqueries");
            let crate::dml::error::DmlExecutionError::Compilation(source) = error else {
                panic!("capability refusal must retain its typed source");
            };
            let connector = source
                .downcast_ref::<novarocks_connector_types::ConnectorError>()
                .expect("original capability author");
            assert_eq!(
                connector.kind(),
                novarocks_connector_types::ConnectorErrorKind::Unsupported
            );
        }
    }

    #[test]
    fn delete_query_like_string_literal_is_not_a_subquery() {
        let columns = [column("label", DataType::Utf8)];
        let predicate = where_expr("label = 'SELECT * FROM system.metadata.materialized_views'");
        super::validate_where(&predicate, &columns)
            .expect("query-looking literal text has no parser-owned query occurrence");
    }

    /// DELETE takes its sink and distribution from the Connector's signed
    /// strategy; another mutation strategy cannot silently choose a fallback.
    #[test]
    fn signed_delete_strategy_selects_its_sink_and_file_shuffle_requirement() {
        use novarocks_connector_api::connector::ConnectorRowMutationStrategy as Strategy;
        use novarocks_sql::planning::dml::DmlWriteSinkMode;
        let (shuffle, sink) = super::delete_write_mode(Strategy::DeletionVector).unwrap();
        assert!(shuffle);
        assert!(matches!(sink, DmlWriteSinkMode::DeletionVectors));
        let (shuffle, sink) = super::delete_write_mode(Strategy::PositionDelete).unwrap();
        assert!(!shuffle);
        assert!(matches!(sink, DmlWriteSinkMode::PositionDeletes));
        for strategy in [Strategy::MergeOnRead, Strategy::EqualityDelete] {
            assert_eq!(
                super::delete_write_mode(strategy).unwrap_err(),
                format!("DELETE cannot be served by row-mutation strategy {strategy:?}"),
            );
        }
    }

    #[test]
    fn delete_position_sink_query_projects_row_identity_and_partition_sources() {
        let target = novarocks_catalog::resolver::ResolvedTableTarget {
            connector_name: novarocks_connector_types::ConnectorName::parse("iceberg")
                .expect("static Iceberg connector name"),
            catalog: "ice".to_string(),
            namespace: "db".to_string(),
            table: "orders".to_string(),
        };
        let sink_columns = vec![
            column("_file", DataType::Utf8),
            column("_pos", DataType::Int64),
            column("region", DataType::Utf8),
        ];
        let where_clause = where_expr("region = 'east' AND amount = 10");

        let query = super::build_delete_position_sink_query(
            &target,
            Some(&where_clause),
            &sink_columns,
            "main",
        )
        .expect("rewrite query");
        let novarocks_sql_parser::ast::SetExpr::Select(select) = query.body.as_ref() else {
            panic!("SELECT");
        };
        assert_eq!(select.selection.as_ref(), Some(&where_clause));
        assert_eq!(select.projection.len(), 3);
        for (item, expected) in select.projection.iter().zip(["_file", "_pos", "region"]) {
            let novarocks_sql_parser::ast::SelectItem::SingleColumn(column) = item else {
                panic!("identity or partition-source column");
            };
            assert!(column.alias.is_none());
            let Expr::Identifier(name) = &column.expression else {
                panic!("identity or partition-source column");
            };
            assert_eq!(name.value, expected);
            assert!(name.quoted);
        }
        let Some(novarocks_sql_parser::ast::Relation::Table(table)) = &select.from else {
            panic!("target table");
        };
        let name = &table.name;
        let version = &table.query_period;
        assert_eq!(
            name.parts
                .iter()
                .map(|part| part.value.as_str())
                .collect::<Vec<_>>(),
            vec!["ice", "db", "orders"]
        );
        assert!(name.parts.iter().all(|part| part.quoted));
        assert!(version.is_none());
    }

    #[test]
    fn delete_position_sink_query_pins_branch_read_snapshot() {
        let target = novarocks_catalog::resolver::ResolvedTableTarget {
            connector_name: novarocks_connector_types::ConnectorName::parse("iceberg")
                .expect("static Iceberg connector name"),
            catalog: "ice".to_string(),
            namespace: "db".to_string(),
            table: "orders".to_string(),
        };
        let sink_columns = vec![
            column("_file", DataType::Utf8),
            column("_pos", DataType::Int64),
        ];
        // A policy can require the row sink even without a user predicate.
        let bare =
            super::build_delete_position_sink_query(&target, None, &sink_columns, "dev").unwrap();
        let ast::SetExpr::Select(bare) = bare.body.as_ref() else {
            panic!("SELECT")
        };
        assert!(bare.selection.is_none());
        let Some(ast::Relation::Table(input)) = &bare.from else {
            panic!("branch target")
        };
        assert!(
            matches!(input.query_period.as_ref().and_then(|p|p.end.as_deref()), Some(Expr::Literal(lit)) if lit.kind==LiteralKind::String("dev".into()))
        );
        let where_clause = where_expr("id = 1");

        let query = super::build_delete_position_sink_query(
            &target,
            Some(&where_clause),
            &sink_columns,
            "dev",
        )
        .expect("rewrite query");
        let novarocks_sql_parser::ast::SetExpr::Select(select) = query.body.as_ref() else {
            panic!("SELECT");
        };
        let Some(novarocks_sql_parser::ast::Relation::Table(table)) = &select.from else {
            panic!("target table");
        };
        let name = &table.name;
        let version = &table.query_period;
        assert_eq!(
            name.parts
                .iter()
                .map(|part| part.value.as_str())
                .collect::<Vec<_>>(),
            vec!["ice", "db", "orders"]
        );
        let version = version.as_ref().expect("branch pin");
        assert!(version.start.is_none());
        assert_eq!(
            version.range_type,
            novarocks_sql_parser::ast::QueryPeriodRangeType::Version
        );
        assert!(
            matches!(version.end.as_deref(), Some(Expr::Literal(literal)) if literal.kind == LiteralKind::String("dev".into()))
        );
    }

    #[test]
    fn delete_position_sink_keeps_branch_bytes_and_user_predicate_positions() {
        let target = novarocks_catalog::resolver::ResolvedTableTarget {
            connector_name: novarocks_connector_types::ConnectorName::parse("iceberg").unwrap(),
            catalog: "ice".into(),
            namespace: "db".into(),
            table: "orders".into(),
        };
        let where_clause = where_expr("id = 1");
        let sink_columns = [
            column("_file", DataType::Utf8),
            column("_pos", DataType::Int64),
        ];
        let branch = "feature\\branch'quoted";
        let query = super::delete_position_sink_query_ast(
            &target,
            Some(&where_clause),
            &sink_columns,
            branch,
        )
        .unwrap();
        let novarocks_sql_parser::ast::SetExpr::Select(select) = query.body.as_ref() else {
            panic!("SELECT");
        };
        assert_eq!(select.selection.as_ref(), Some(&where_clause));
        let Some(novarocks_sql_parser::ast::Relation::Table(table)) = &select.from else {
            panic!("target table");
        };
        let version = table.query_period.as_ref().expect("branch pin");
        assert!(
            matches!(version.end.as_deref(), Some(Expr::Literal(literal)) if literal.kind == LiteralKind::String(branch.into()))
        );
    }

    #[test]
    fn delete_position_sink_retains_boolean_grouping_and_source_leaves() {
        use novarocks_sql_parser::ast::{self, Visit};
        #[derive(Default)]
        struct Leaves(Vec<Expr>);
        impl ast::Visit for Leaves {
            fn visit_expr(&mut self, expression: &Expr) {
                if matches!(expression, Expr::Identifier(_) | Expr::Literal(_)) {
                    self.0.push(expression.clone());
                }
                ast::walk_expr(self, expression);
            }
        }
        let target = novarocks_catalog::resolver::ResolvedTableTarget {
            connector_name: novarocks_connector_types::ConnectorName::parse("iceberg").unwrap(),
            catalog: "ice".into(),
            namespace: "db".into(),
            table: "orders".into(),
        };
        let columns = [
            column("_file", DataType::Utf8),
            column("_pos", DataType::Int64),
        ];
        for operator in ["OR", "AND"] {
            for count in [4, 8] {
                let input = (1..=count)
                    .map(|value| format!("id = {value}"))
                    .collect::<Vec<_>>()
                    .join(&format!(" {operator} "));
                let original = where_expr(&input);
                let query = super::build_delete_position_sink_query(
                    &target,
                    Some(&original),
                    &columns,
                    "main",
                )
                .unwrap();
                let ast::SetExpr::Select(select) = query.body.as_ref() else {
                    panic!("DELETE selection query");
                };
                let actual = select.selection.as_ref().unwrap();
                let Expr::Logical(original_logical) = &original else {
                    panic!("original logical chain");
                };
                let Expr::Logical(actual_logical) = actual else {
                    panic!("generated logical chain");
                };
                assert_eq!(actual_logical.operator, original_logical.operator);
                assert_eq!(actual_logical.terms.len(), count);
                for (actual_term, original_term) in
                    actual_logical.terms.iter().zip(&original_logical.terms)
                {
                    assert_eq!(actual_term, original_term, "{input}");
                    assert_eq!(actual_term.span(), original_term.span(), "{input}");
                }
                assert_eq!(actual, &original, "{input}");
                let mut original_leaves = Leaves::default();
                let mut actual_leaves = Leaves::default();
                original_leaves.visit_expr(&original);
                actual_leaves.visit_expr(actual);
                assert_eq!(actual_leaves.0, original_leaves.0, "{input}");
            }
        }
        let predicate = where_expr(
            "id <= 18000 OR (id > 20000 AND id <= 38000) \
             OR (id > 40000 AND id <= 58000) OR (id > 60000 AND id <= 78000)",
        );
        let query =
            super::build_delete_position_sink_query(&target, Some(&predicate), &columns, "main")
                .unwrap();
        let ast::SetExpr::Select(select) = query.body.as_ref() else {
            panic!("DELETE selection query");
        };
        let actual = select.selection.as_ref().unwrap();
        assert_eq!(actual, &predicate);
        let Expr::Logical(logical) = actual else {
            panic!("original OR chain");
        };
        assert_eq!(logical.operator, ast::LogicalOperator::Or);
        assert_eq!(logical.terms.len(), 4);
        for term in &logical.terms[1..] {
            let Expr::Logical(group) = term else {
                panic!("original grouped AND");
            };
            assert_eq!(group.operator, ast::LogicalOperator::And);
            assert_eq!(group.terms.len(), 2);
        }
    }

    // --------------- Timestamp predicate tests ---------------

    #[test]
    fn delete_accepts_typed_timestamp_predicates_for_sql_planning() {
        for literal in ["2020-01-01 00:00:00", "2020-01-01 00:00:00.5"] {
            let filter = where_expr(&format!("ts = TIMESTAMP '{literal}'"));
            super::validate_where(&filter, &columns_with_timestamp())
                .unwrap_or_else(|error| panic!("`{literal}` must reach SQL planning: {error}"));
        }
    }

    #[test]
    fn delete_validate_rejects_a_malformed_datetime_literal() {
        let expr = Expr::Literal(Literal {
            kind: LiteralKind::String("2020-01-01T00:00:00".to_string()),
            span: Span::new(0, 21),
        });
        let error = super::validate_value_for_column(
            &expr,
            &columns_with_timestamp(),
            "ts",
            expr.span(),
            None,
        )
        .expect_err("ISO-8601 `T` separator is not the accepted DATETIME form");
        let crate::dml::error::DmlExecutionError::Engine(error) = error else {
            panic!("expected the original DATETIME validation error");
        };
        assert!(error.contains("DATETIME"), "{error}");
    }
    #[tokio::test]
    async fn delete_probe_and_position_sink_reuse_the_original_owner_groups() {
        use novarocks_access_control_testkit::TestUserGroups;
        use novarocks_query::preparation::access_checks::complete_view_owners;
        use novarocks_query::preparation::testing::test_request_context;
        use novarocks_sql::compiler::{
            CatalogRelationFact, RootDistributionRequirement, SqlCompileIntent,
            SqlDmlCatalogPreparation, SqlSessionContext,
        };
        use novarocks_sql::planning::catalog::{
            SqlViewColumn, SqlViewDefinition, SqlViewDialect, SqlViewOrigin,
        };
        use std::sync::Arc;
        let target = novarocks_catalog::resolver::ResolvedTableTarget {
            connector_name: novarocks_connector_types::ConnectorName::parse("iceberg").unwrap(),
            catalog: "ice".into(),
            namespace: "db".into(),
            table: "orders".into(),
        };
        let request = test_request_context(Some("ice"), "db");
        let predicate = where_expr("id IN (SELECT id FROM allowed)");
        let probe =
            super::super::absorption::predicate_query(&target, Some(predicate.clone())).unwrap();
        let sink = super::build_delete_position_sink_query(
            &target,
            Some(&predicate),
            &[
                column("_file", DataType::Utf8),
                column("_pos", DataType::Int64),
            ],
            "main",
        )
        .unwrap();
        let groups = TestUserGroups::default();
        groups
            .groups
            .lock()
            .unwrap()
            .insert("etl".into(), Ok(vec!["loaders".into()]));
        let stop = novarocks_resource_api::stop::StopSource::new();
        for query in [probe, sink] {
            let execution = request.execution().clone();
            let preparation = SqlDmlCatalogPreparation::try_new_for_intent(
                execution.sql_statement_input(Box::new(query), false),
                SqlSessionContext {
                    sql_semantics: execution.sql_semantics().clone(),
                    current_catalog: Some("ice".into()),
                    current_database: "db".into(),
                    optimizer_settings: execution.optimizer_settings().clone(),
                },
                novarocks_query::preparation::planning::sql_compile_control_from_execution(
                    &execution,
                ),
                SqlCompileIntent::IcebergWrite {
                    root_distribution: RootDistributionRequirement::Any,
                },
            )
            .unwrap();
            let need = preparation
                .needs()
                .iter()
                .find(|need| need.relation().table == "allowed")
                .unwrap();
            let definition = Arc::new(SqlViewDefinition {
                materialized: false,
                execution_mode: novarocks_connector_types::ViewExecutionMode::Definer {
                    owner: "etl".into(),
                },
                identity: need.relation().clone(),
                origin: SqlViewOrigin::Iceberg {
                    uuid: [7; 16],
                    version_id: 1,
                },
                dialect: SqlViewDialect::Trino,
                version: "v1".into(),
                raw_sql: "SELECT 1 AS id".into(),
                default_catalog: "ice".into(),
                default_database: "db".into(),
                columns: Arc::from([SqlViewColumn {
                    name: "id".into(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int32,
                        false,
                    ),
                }]),
            });
            let mut facts = [CatalogRelationFact::view(need, definition).unwrap()];
            complete_view_owners(&mut facts, execution.view_owners(), &groups, &stop.view())
                .await
                .unwrap();
            assert_eq!(facts[0].view_owner().unwrap().groups(), ["loaders"]);
            groups.groups.lock().unwrap().clear();
        }
        assert_eq!(*groups.calls.lock().unwrap(), ["etl"]);
    }
}
