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

use std::collections::HashSet;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, TimeUnit};

use crate::catalog_application::query_bindings::QueryTableBindingStore;
use crate::query_execution::kernels::DmlExecutionKernel;
use crate::query_execution::planning::write_sink::{
    admit_session_connector_write_target, dml_write_plan_input_for_admitted_target,
};
use novarocks_connector_api::connector::{
    ConnectorWriteAdmissionPurpose, ConnectorWriteInputRequest, ConnectorWriteIntent,
};
use novarocks_connector_types::ConnectorWriteFieldRequest;
use novarocks_query::admitted_query_context::QueryExecutionContext;
use novarocks_sql::literal::{parse_date_string_to_days, parse_datetime_string_to_micros};
use novarocks_sql::planning::dml::DmlWriteSinkMode;
use novarocks_sql::planning::query_execution::FrozenConnectorScanIdentity;
use novarocks_sql::semantic::Literal as SqlLiteral;
use novarocks_sql_parser::ast::{Expr, LiteralKind, Query};
use novarocks_sql_parser::{ast, build};

type Literal = SqlLiteral;

#[cfg(novarocks_dev_controls)]
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct PreparedEqualityDelete {
    columns: Vec<String>,
    statement: Arc<ast::TrinoTableExecute>,
    rows_argument: usize,
}

#[cfg(novarocks_dev_controls)]
impl PreparedEqualityDelete {
    pub(crate) fn from_bound(
        source: &str,
        statement: &Arc<ast::TrinoTableExecute>,
        bound: novarocks_query::sql::table_procedure::BoundTableProcedure<'_>,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Self, novarocks_query::session_error::QueryServiceError> {
        use novarocks_connector_types::DdlPropertyValue;
        use novarocks_query::{
            session_error::{QueryServiceError, QueryServiceErrorKind},
            sql::table_procedure::{
                BoundProcedureArgument as Argument, BoundProcedureValue as Value,
                TableProcedureKind, invalid_procedure_argument,
            },
        };
        use novarocks_scalar_types::CompilePhase;

        let invariant = || {
            QueryServiceError::new(
                QueryServiceErrorKind::Internal,
                "Equality-delete input differs from its original procedure declaration",
            )
        };
        if bound.declaration().kind() != TableProcedureKind::AddEqualityDelete {
            return Err(invariant());
        }
        let mut arguments = bound.into_arguments();
        let checkpoint = |units| {
            control
                .checkpoint(CompilePhase::Validate, units)
                .map_err(QueryServiceError::from_compile_control)
        };
        let missing = |span, slot: &str| {
            invalid_procedure_argument(
                source,
                span,
                format!("Table procedure ADD_EQUALITY_DELETE argument '{slot}' is required"),
            )
        };
        checkpoint(0)?;
        let (columns, columns_span) = match arguments.next() {
            Some((
                _,
                Argument::Present {
                    value: Value::Value(DdlPropertyValue::ArrayVarchar(columns)),
                    span,
                },
            )) => (columns, span.unwrap_or(statement.span)),
            Some((_, Argument::Omitted)) => return Err(missing(statement.span, "columns")),
            Some((_, Argument::ExplicitDefault(span))) => return Err(missing(span, "columns")),
            _ => return Err(invariant()),
        };
        if columns.is_empty() {
            return Err(invalid_procedure_argument(
                source,
                columns_span,
                "ADD EQUALITY DELETE requires at least one equality column",
            ));
        }
        let columns = columns
            .into_iter()
            .map(|value| {
                checkpoint(1)?;
                value.ok_or_else(|| {
                    invalid_procedure_argument(
                        source,
                        columns_span,
                        "ADD EQUALITY DELETE columns cannot contain NULL",
                    )
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let (rows, rows_span) = match arguments.next() {
            Some((
                _,
                Argument::Present {
                    value: Value::EqualityRows(rows),
                    span,
                },
            )) => (rows, span.unwrap_or(statement.span)),
            Some((_, Argument::Omitted)) => return Err(missing(statement.span, "rows")),
            Some((_, Argument::ExplicitDefault(span))) => return Err(missing(span, "rows")),
            _ => return Err(invariant()),
        };
        if arguments.next().is_some() {
            return Err(invariant());
        }
        let rows_argument = statement
            .arguments
            .iter()
            .position(|argument| std::ptr::eq(&argument.value, rows))
            .ok_or_else(invariant)?;
        let Expr::Array(array) = rows else {
            return Err(invalid_procedure_argument(
                source,
                rows_span,
                "ADD EQUALITY DELETE rows must be ARRAY[ROW(...), ...]",
            ));
        };
        if array.values.is_empty() {
            return Err(invalid_procedure_argument(
                source,
                rows_span,
                "ADD EQUALITY DELETE requires at least one row",
            ));
        }
        for row in &array.values {
            checkpoint(1)?;
            let novarocks_sql_parser::ast::Expr::Row(row) = row else {
                return Err(invalid_procedure_argument(
                    source,
                    row.span(),
                    "ADD EQUALITY DELETE rows must be ROW constructors",
                ));
            };
            for field in &row.fields {
                checkpoint(1)?;
                if field.name.is_some() {
                    return Err(invalid_procedure_argument(
                        source,
                        field.span,
                        "ADD EQUALITY DELETE rows must have unnamed fields",
                    ));
                }
            }
        }
        checkpoint(0)?;
        Ok(Self {
            columns,
            statement: Arc::clone(statement),
            rows_argument,
        })
    }

    fn row_cells(
        &self,
    ) -> impl ExactSizeIterator<Item = impl ExactSizeIterator<Item = &Expr>> + Clone {
        // The bound slot points into this retained immutable AST. Its array,
        // row boundaries and unnamed fields were checked by the constructor.
        let Expr::Array(array) = &self.statement.arguments[self.rows_argument].value else {
            unreachable!("admitted equality-delete row array")
        };
        array.values.iter().map(|row| {
            let novarocks_sql_parser::ast::Expr::Row(row) = row else {
                unreachable!("admitted equality-delete row")
            };
            row.fields.iter().map(|field| &field.expression)
        })
    }
}

#[cfg(novarocks_dev_controls)]
fn require_iceberg_target(
    target: &crate::catalog_application::resolver::TargetBackend,
) -> Result<(), crate::catalog_application::resolver::TargetResolutionError> {
    if target.provider_id.as_str() != "iceberg" {
        return Err((format!(
            "ADD EQUALITY DELETE only supports iceberg backends, got `{}`",
            target.provider_id.as_str()
        ))
        .into());
    }
    Ok(())
}

#[cfg(novarocks_dev_controls)]
pub(super) async fn prepare_equality_delete_statement_async(
    state: &DmlExecutionKernel,
    statement: &PreparedEqualityDelete,
    target: &crate::catalog_application::resolver::TargetBackend,
    target_ref: &str,
    planning_pin: novarocks_connector_api::connector::ConnectorControlPlanningPin,
    execution: QueryExecutionContext,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    begin_receiving: Arc<crate::query_execution::write_session::WriteBeginReceiving>,
) -> Result<super::PreparedDeleteWrite, crate::dml::error::DmlExecutionError> {
    require_iceberg_target(target)?;
    if target_ref != "main" {
        return Err("ADD EQUALITY DELETE procedure requires its admitted main target".into());
    }
    // Preserve the original MV guard before metadata loading and admission.
    crate::mv::domain::iceberg_guard::reject_if_iceberg_mv_table_with_planning_pin_and_context_async(
        state.mv_storage_observation().as_ref(),
        &planning_pin,
        state.mv_readiness().as_ref(),
        target,
        crate::mv::domain::iceberg_guard::IcebergMvUserMutation::Delete,
        connector_context.clone(),
    ).await?;
    let target_binding =
        super::load_equality_delete_target_async(target, planning_pin, connector_context).await?;
    let preparation = EqualityDeletePreparation {
        state,
        target,
        target_ref,
        target_binding,
        execution,
        connector_context,
        begin_receiving,
    };
    prepare_equality_delete_rows(preparation, &statement.columns, statement.row_cells()).await
}

#[cfg(novarocks_dev_controls)]
struct EqualityDeletePreparation<'a> {
    state: &'a DmlExecutionKernel,
    target: &'a crate::catalog_application::resolver::TargetBackend,
    target_ref: &'a str,
    target_binding: crate::connector::write_target::ConnectorWriteTargetBinding,
    execution: QueryExecutionContext,
    connector_context: &'a novarocks_connector_api::connector::ConnectorRequestContext,
    begin_receiving: Arc<crate::query_execution::write_session::WriteBeginReceiving>,
}

#[cfg(novarocks_dev_controls)]
async fn prepare_equality_delete_rows<'a>(
    preparation: EqualityDeletePreparation<'_>,
    column_names: &[String],
    row_expressions: impl ExactSizeIterator<Item = impl ExactSizeIterator<Item = &'a Expr>> + Clone,
) -> Result<super::PreparedDeleteWrite, crate::dml::error::DmlExecutionError> {
    let EqualityDeletePreparation {
        state,
        target,
        target_ref,
        target_binding,
        execution,
        connector_context,
        begin_receiving,
    } = preparation;
    let rows = row_expressions
        .clone()
        .map(|row| row.map(lower_literal).collect())
        .collect::<Result<Vec<Vec<_>>, _>>()?;
    let write_lease = target_binding
        .planning_pin()
        .derive_write_lease()
        .map_err(|error| format!("derive equality-delete write lease: {error}"))?;
    let input = resolve_equality_delete_input(target_binding.metadata(), column_names, &rows)?;
    // Keep RefHead observation on this exact generation before actual begin.
    crate::connector::metadata_read_reference_facts_with_planning_pin_async(
        target_binding.planning_pin().clone(),
        connector_context.clone(),
        &target.namespace,
        &target.table,
    )
    .await?;
    let write_session = super::begin_delete_write_session_async(
        state,
        target_binding.planning_pin(),
        &write_lease,
        crate::query_execution::dml::iceberg_writer::connector_write_begin_request(
            target,
            target_ref,
            ConnectorWriteIntent::RowDelta,
            ConnectorWriteInputRequest::EqualityDelete {
                equality_fields: input.fields.clone(),
            },
            ConnectorWriteAdmissionPurpose::OrdinaryDml,
            novarocks_connector_api::connector::write_stack::ConnectorWriteSessionFlavor::Ordinary,
            connector_context.clone(),
        )?,
        begin_receiving.as_ref(),
    )
    .await?;
    // Provider admission deliberately precedes literal carrier checks. A
    // rejection here leaves the accepted session in the original receiving.
    let delete_fields = input.validate(&rows)?;
    let delete_query = equality_delete_sink_query_ast(&delete_fields, row_expressions)?;
    let (sql_write_input, table_bindings) =
        bind_equality_delete_write(target, target_binding.planning_pin(), &write_session)?;
    Ok(super::PreparedDeleteWrite {
        match_read: None,
        state: state.clone(),
        target: target.clone(),
        delete_query,
        write_plan: super::DeleteWritePlan::Direct(sql_write_input),
        table_bindings,
        execution,
        connector_context: connector_context.clone(),
        write_session,
    })
}

fn lower_literal(expression: &novarocks_sql_parser::ast::Expr) -> Result<Literal, String> {
    let literal = match expression {
        novarocks_sql_parser::ast::Expr::Literal(literal) => literal,
        novarocks_sql_parser::ast::Expr::Unary(unary)
            if unary.operator == novarocks_sql_parser::ast::UnaryOperator::Minus =>
        {
            let novarocks_sql_parser::ast::Expr::Literal(_) = unary.expression.as_ref() else {
                return Err("ADD EQUALITY DELETE accepts literal values only".to_string());
            };
            return match lower_literal(&unary.expression)? {
                Literal::Int(value) => value
                    .checked_neg()
                    .map(Literal::Int)
                    .ok_or_else(|| "ADD EQUALITY DELETE numeric negation overflows i64".into()),
                Literal::Float(value) => Ok(Literal::Float(-value)),
                _ => Err("ADD EQUALITY DELETE accepts numeric negation only".into()),
            };
        }
        _ => return Err("ADD EQUALITY DELETE accepts literal values only".to_string()),
    };
    match &literal.kind {
        LiteralKind::Null => Ok(Literal::Null),
        LiteralKind::Boolean(value) => Ok(Literal::Bool(*value)),
        LiteralKind::String(value) => Ok(Literal::String(value.clone())),
        LiteralKind::Long { parsed_value, .. } => Ok(Literal::Int(*parsed_value)),
        LiteralKind::Double(value) => Ok(Literal::Float(value.get())),
        LiteralKind::Decimal(value) => value
            .parse::<i64>()
            .map(Literal::Int)
            .or_else(|_| value.parse::<f64>().map(Literal::Float))
            .map_err(|_| format!("unsupported ADD EQUALITY DELETE numeric literal `{value}`")),
        LiteralKind::Binary(_) => Err("unsupported ADD EQUALITY DELETE binary literal".into()),
        LiteralKind::Generic(_) | LiteralKind::Interval(_) => {
            Err("unsupported ADD EQUALITY DELETE typed literal".into())
        }
    }
}

fn bind_equality_delete_write(
    target: &crate::catalog_application::resolver::TargetBackend,
    planning_pin: &novarocks_connector_api::connector::ConnectorControlPlanningPin,
    write_session: &crate::query_execution::write_session::ConnectorWriteSession,
) -> Result<
    (
        novarocks_sql::planning::dml::DmlWritePlanInput,
        Arc<QueryTableBindingStore>,
    ),
    String,
> {
    let table_bindings = Arc::new(QueryTableBindingStore::try_new()?);
    // The plan's target is the one the session sealed, so the plan and the
    // writer's recipe carry the same signed input.
    let target_binding = admit_session_connector_write_target(
        table_bindings.as_ref(),
        FrozenConnectorScanIdentity::new(
            target.catalog.clone(),
            target.namespace.clone(),
            target.table.clone(),
        ),
        crate::query_execution::dml::iceberg_writer::sole_session_write_target(write_session)?,
        planning_pin.clone(),
    )?;
    let sql_write_input = dml_write_plan_input_for_admitted_target(
        table_bindings.as_ref(),
        target_binding,
        DmlWriteSinkMode::EqualityDeletes,
        novarocks_sql::planning::dml::ConnectorWriteInputBinding::RootOutputByOrdinal,
    )?;

    Ok((sql_write_input, table_bindings))
}

#[cfg(test)]
fn build_equality_delete_sink_query(
    delete_columns: &[ConnectorWriteFieldRequest],
    rows: &[Vec<Expr>],
) -> Result<Query, String> {
    equality_delete_sink_query_ast(delete_columns, rows.iter().map(|row| row.iter()))
}

fn equality_delete_sink_query_ast<'a>(
    delete_columns: &[ConnectorWriteFieldRequest],
    rows: impl ExactSizeIterator<Item = impl ExactSizeIterator<Item = &'a Expr>>,
) -> Result<Query, String> {
    if delete_columns.is_empty() {
        return Err("ADD EQUALITY DELETE requires at least one equality column".to_string());
    }
    if rows.len() == 0 {
        return Err("ADD EQUALITY DELETE sink query requires at least one row".to_string());
    }
    let mut values = Vec::with_capacity(rows.len());
    for row in rows {
        if row.len() != delete_columns.len() {
            return Err(format!(
                "ADD EQUALITY DELETE row has {} values, expected {}",
                row.len(),
                delete_columns.len()
            ));
        }
        values.push(
            row.zip(delete_columns)
                .map(|(value, column)| {
                    equality_delete_literal_ast(value, column.field().data_type())
                })
                .collect::<Result<Vec<_>, _>>()?,
        );
    }
    let alias = "__nr_eqdel";
    let projection = delete_columns
        .iter()
        .map(|column| {
            let value_type = column.execution_type().ok_or_else(|| {
                "equality-delete source lacks its complete execution declaration".to_string()
            })?;
            let column_name = column.field().name();
            Ok(build::item(
                build::cast(
                    build::column(build::ident(alias, true), build::ident(column_name, true)),
                    novarocks_sql::sql_type_syntax(value_type)
                        .map_err(|error| error.to_string())?,
                ),
                Some(build::ident(column_name, true)),
            ))
        })
        .collect::<Result<Vec<_>, String>>()?;
    let values = build::values(values)
        .map_err(|error| format!("internal equality-delete query construction failed: {error}"))?;
    let source = build::alias(
        build::derived(build::query(values)),
        build::ident(alias, true),
        Some(
            delete_columns
                .iter()
                .map(|column| build::ident(column.field().name(), true))
                .collect(),
        ),
    );
    let select = build::select(projection, Some(source), None, None)
        .map_err(|error| format!("internal equality-delete query construction failed: {error}"))?;
    Ok(build::query(ast::SetExpr::Select(
        novarocks_sql_parser::ast::AstBox::new(select),
    )))
}

fn equality_delete_literal_ast(value: &Expr, data_type: &DataType) -> Result<Expr, String> {
    // Preserve the existing literal-only admission, but never render its lossy
    // semantic projection back into SQL syntax.
    lower_literal(value)?;
    if let Expr::Literal(literal) = value
        && let LiteralKind::String(text) = &literal.kind
        && matches!(
            data_type,
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView
        )
    {
        let bytes = novarocks_sql::literal::latin1_string_to_bytes(text)?;
        return Ok(Expr::Literal(ast::Literal {
            kind: LiteralKind::Binary(bytes),
            span: literal.span,
        }));
    }
    Ok(value.clone())
}

/// Keep the admitted provider's complete binding beside the unchanged literal
/// validation projection; a Field never re-authors its semantic domain.
fn equality_delete_input_fields(
    metadata: &novarocks_connector_api::connector::ConnectorTableMetadata,
    columns: &[Field],
) -> Result<Vec<ConnectorWriteFieldRequest>, String> {
    columns
        .iter()
        .map(|column| {
            let ordinal = metadata
                .schema()
                .fields()
                .iter()
                .position(|field| field.name().eq_ignore_ascii_case(column.name()))
                .ok_or_else(|| {
                    format!(
                        "column `{}` not found in iceberg table schema",
                        column.name()
                    )
                })?;
            let value = metadata
                .execution_schema()
                .bindings()
                .get(ordinal)
                .ok_or_else(|| {
                    "equality-delete key lacks its complete provider declaration".to_string()
                })?;
            // Only an exact provider input can supply the canonical field.
            // Retain the original equality domain when a data-writer override
            // changes that domain, as with a plain Fixed storage field.
            let (input, value) = metadata
                .planning_facts
                .column_facts()
                .get(ordinal)
                .and_then(|facts| facts.write_input())
                .map_or((column, value), |input| {
                    if input.execution_type() == Some(value) {
                        (input.field(), value)
                    } else {
                        (column, input.storage_type().unwrap_or(value))
                    }
                });
            ConnectorWriteFieldRequest::try_new_typed(input.clone(), value.clone())
                .map_err(|error| error.to_string())
        })
        .collect()
}

/// Resolve the declared equality key columns from neutral connector metadata,
/// then validate every literal against them.
///
/// This used to build an Arrow `RecordBatch` from the same literals. Nothing
/// consumed that batch: the values reach the writer as the `VALUES` syntax
/// [`equality_delete_sink_query_ast`] constructs, and the only thing the caller
/// read off the batch was `num_rows() == 0`. What the array builder did
/// contribute was literal validation, so that is all this keeps.
///
/// The column set comes from `ConnectorTableMetadata` rather than the provider's
/// Iceberg schema, the same substitution `insert_columns_from_connector_metadata`
/// makes for INSERT: `schema` is the full physical Arrow schema with hidden
/// columns marked rather than removed, and `write_input` is the
/// provider-signed DML write type for the columns whose write encoding differs
/// from their read encoding (ADR-0055 decision 5).
fn resolve_equality_delete_key_columns(
    table_metadata: &novarocks_connector_api::connector::ConnectorTableMetadata,
    column_names: &[String],
    rows: &[Vec<Literal>],
) -> Result<Vec<Field>, String> {
    crate::connector::require_current_write_authority(&table_metadata.planning_facts)?;
    if column_names.is_empty() {
        return Err("ADD EQUALITY DELETE requires at least one equality column".to_string());
    }
    let mut seen = HashSet::new();
    for name in column_names {
        let lowered = name.to_ascii_lowercase();
        if !seen.insert(lowered) {
            return Err(format!(
                "ADD EQUALITY DELETE has duplicate equality column `{name}`"
            ));
        }
    }
    for row in rows {
        if row.len() != column_names.len() {
            return Err(format!(
                "ADD EQUALITY DELETE row has {} values, expected {}",
                row.len(),
                column_names.len()
            ));
        }
    }

    let mut delete_columns = Vec::with_capacity(column_names.len());
    for column_name in column_names {
        let (ordinal, field) = table_metadata
            .schema()
            .fields()
            .iter()
            .enumerate()
            .find(|(_, field)| field.name().eq_ignore_ascii_case(column_name))
            .ok_or_else(|| format!("column `{column_name}` not found in iceberg table schema"))?;
        // Equality keys retain their original read/storage declaration. The
        // data writer's canonical Fixed licence never authorizes a delete key.
        let _ = ordinal;
        delete_columns.push(field.as_ref().clone());
    }

    Ok(delete_columns)
}

fn validate_equality_delete_columns(
    columns: &[Field],
    rows: &[Vec<Literal>],
) -> Result<(), String> {
    for column in columns {
        ensure_supported_equality_key_type(column.data_type(), column.name())?;
    }
    for (ordinal, column) in columns.iter().enumerate() {
        let values = rows.iter().map(|row| &row[ordinal]).collect::<Vec<_>>();
        validate_equality_literals(column, &values)?;
    }
    Ok(())
}

/// The legacy local projection remains useful for isolated literal validation
/// tests. Production first asks its exact provider generation for admission.
#[cfg(test)]
fn equality_delete_key_columns(
    metadata: &novarocks_connector_api::connector::ConnectorTableMetadata,
    names: &[String],
    rows: &[Vec<Literal>],
) -> Result<Vec<Field>, String> {
    let columns = resolve_equality_delete_key_columns(metadata, names, rows)?;
    validate_equality_delete_columns(&columns, rows)?;
    Ok(columns)
}

/// The same exact signed input is retained across Provider admission. UUID
/// and Variant rejection belongs to the Provider before carrier validation.
struct EqualityDeleteInput {
    columns: Vec<Field>,
    fields: Vec<ConnectorWriteFieldRequest>,
}

impl EqualityDeleteInput {
    fn validate(self, rows: &[Vec<Literal>]) -> Result<Vec<ConnectorWriteFieldRequest>, String> {
        validate_equality_delete_columns(&self.columns, rows)?;
        Ok(self.fields)
    }
}

fn resolve_equality_delete_input(
    metadata: &novarocks_connector_api::connector::ConnectorTableMetadata,
    names: &[String],
    rows: &[Vec<Literal>],
) -> Result<EqualityDeleteInput, String> {
    let columns = resolve_equality_delete_key_columns(metadata, names, rows)?;
    if rows.is_empty() {
        return Err("ADD EQUALITY DELETE requires at least one row".to_string());
    }
    let fields = equality_delete_input_fields(metadata, &columns)?;
    Ok(EqualityDeleteInput { columns, fields })
}

#[cfg(test)]
fn prepare_equality_delete_input<T>(
    metadata: &novarocks_connector_api::connector::ConnectorTableMetadata,
    names: &[String],
    rows: &[Vec<Literal>],
    begin_session: impl FnOnce(&[ConnectorWriteFieldRequest]) -> Result<T, String>,
) -> Result<(Vec<ConnectorWriteFieldRequest>, T), String> {
    let input = resolve_equality_delete_input(metadata, names, rows)?;
    let session = begin_session(&input.fields)?;
    let fields = input.validate(rows)?;
    Ok((fields, session))
}

/// Reject an equality key column whose write type this statement cannot encode.
///
/// The two rejections the Iceberg-typed predecessor produced here are kept:
/// variant columns, which are never equality-delete keys, and every type the
/// literal validator below has no rule for. `LargeBinary` is the write-target
/// Arrow type the provider signs for an Iceberg variant column, the same
/// spelling `arrow_data_type_to_sql_type` maps to `SqlType::Variant`.
fn ensure_supported_equality_key_type(
    data_type: &DataType,
    column_name: &str,
) -> Result<(), String> {
    if matches!(data_type, DataType::LargeBinary) {
        return Err(format!(
            "ADD EQUALITY DELETE column `{column_name}` is variant; variant columns cannot be equality-delete keys"
        ));
    }
    if !matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(_, _)
            | DataType::Utf8
            | DataType::Date32
            | DataType::Time64(TimeUnit::Microsecond)
            | DataType::Timestamp(TimeUnit::Microsecond, _)
    ) {
        return Err(unsupported_equality_key_type(data_type, column_name));
    }
    Ok(())
}

fn unsupported_equality_key_type(data_type: &DataType, column_name: &str) -> String {
    format!(
        "ADD EQUALITY DELETE does not yet support equality column `{column_name}` with arrow type {data_type:?}"
    )
}

/// Every rejection the discarded Arrow array builder produced, with none of the
/// arrays. The accepted literal set per column type is unchanged.
fn validate_equality_literals(column: &Field, values: &[&Literal]) -> Result<(), String> {
    ensure_nullability(column, values)?;
    match column.data_type() {
        DataType::Boolean => values.iter().try_for_each(|value| match value {
            Literal::Null | Literal::Bool(_) => Ok(()),
            other => Err(format!(
                "literal {:?} is not valid for BOOLEAN equality column `{}`",
                other,
                column.name()
            )),
        }),
        DataType::Int8 | DataType::Int16 => values.iter().try_for_each(|value| {
            let parsed = match value {
                Literal::Null => return Ok(()),
                Literal::Int(v) => Some(*v),
                Literal::String(v) => v.trim().parse::<i64>().ok(),
                _ => None,
            };
            let valid = parsed.is_some_and(|value| match column.data_type() {
                DataType::Int8 => i8::try_from(value).is_ok(),
                DataType::Int16 => i16::try_from(value).is_ok(),
                _ => unreachable!(),
            });
            if valid {
                Ok(())
            } else {
                Err(format!(
                    "literal {value:?} is not valid or is out of range for {:?} equality column `{}`",
                    column.data_type(),
                    column.name()
                ))
            }
        }),
        DataType::Int32 => values.iter().try_for_each(|value| match value {
            Literal::Null => Ok(()),
            Literal::Int(v) => i32::try_from(*v).map(|_| ()).map_err(|_| {
                format!(
                    "literal {v} is out of range for INT equality column `{}`",
                    column.name()
                )
            }),
            Literal::String(v) => v.trim().parse::<i32>().map(|_| ()).map_err(|_| {
                format!(
                    "literal `{v}` is not valid for INT equality column `{}`",
                    column.name()
                )
            }),
            other => Err(format!(
                "literal {:?} is not valid for INT equality column `{}`",
                other,
                column.name()
            )),
        }),
        DataType::Int64 => values.iter().try_for_each(|value| match value {
            Literal::Null | Literal::Int(_) => Ok(()),
            Literal::String(v) => v.trim().parse::<i64>().map(|_| ()).map_err(|_| {
                format!(
                    "literal `{v}` is not valid for LONG equality column `{}`",
                    column.name()
                )
            }),
            other => Err(format!(
                "literal {:?} is not valid for LONG equality column `{}`",
                other,
                column.name()
            )),
        }),
        DataType::Float32 => values.iter().try_for_each(|value| match value {
            Literal::Null | Literal::Int(_) | Literal::Float(_) => Ok(()),
            Literal::String(v) => v.trim().parse::<f32>().map(|_| ()).map_err(|_| {
                format!(
                    "literal `{v}` is not valid for FLOAT equality column `{}`",
                    column.name()
                )
            }),
            other => Err(format!(
                "literal {:?} is not valid for FLOAT equality column `{}`",
                other,
                column.name()
            )),
        }),
        DataType::Float64 => values.iter().try_for_each(|value| match value {
            Literal::Null | Literal::Int(_) | Literal::Float(_) => Ok(()),
            Literal::String(v) => v.trim().parse::<f64>().map(|_| ()).map_err(|_| {
                format!(
                    "literal `{v}` is not valid for DOUBLE equality column `{}`",
                    column.name()
                )
            }),
            other => Err(format!(
                "literal {:?} is not valid for DOUBLE equality column `{}`",
                other,
                column.name()
            )),
        }),
        DataType::Decimal128(_, scale) => values.iter().try_for_each(|value| match value {
            Literal::Null => Ok(()),
            Literal::Int(v) => scale_i128_decimal(i128::from(*v), *scale).map(|_| ()),
            Literal::Float(v) => parse_decimal_literal_to_i128(&v.to_string(), *scale).map(|_| ()),
            Literal::String(v) => parse_decimal_literal_to_i128(v, *scale).map(|_| ()),
            other => Err(format!(
                "literal {:?} is not valid for DECIMAL equality column `{}`",
                other,
                column.name()
            )),
        }),
        DataType::Utf8 => values.iter().try_for_each(|value| match value {
            Literal::Null | Literal::String(_) | Literal::Date(_) => Ok(()),
            other => Err(format!(
                "literal {:?} is not valid for STRING equality column `{}`",
                other,
                column.name()
            )),
        }),
        DataType::Date32 => values.iter().try_for_each(|value| match value {
            Literal::Null => Ok(()),
            Literal::Date(v) | Literal::String(v) => parse_date_string_to_days(v).map(|_| ()),
            other => Err(format!(
                "literal {:?} is not valid for DATE equality column `{}`",
                other,
                column.name()
            )),
        }),
        DataType::Time64(TimeUnit::Microsecond) => {
            values.iter().try_for_each(|value| match value {
                Literal::Null => Ok(()),
                Literal::String(v) => parse_time_literal_to_micros(v).map(|_| ()),
                other => Err(format!(
                    "literal {:?} is not valid for TIME equality column `{}`",
                    other,
                    column.name()
                )),
            })
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            values.iter().try_for_each(|value| match value {
                Literal::Null => Ok(()),
                Literal::Date(v) | Literal::String(v) => {
                    parse_datetime_string_to_micros(v).map(|_| ())
                }
                other => Err(format!(
                    "literal {:?} is not valid for TIMESTAMP equality column `{}`",
                    other,
                    column.name()
                )),
            })
        }
        // Unreachable: `ensure_supported_equality_key_type` already rejected
        // every type without a rule above. Kept so the two lists cannot drift
        // apart silently.
        other => Err(unsupported_equality_key_type(other, column.name())),
    }
}

fn ensure_nullability(column: &Field, values: &[&Literal]) -> Result<(), String> {
    if column.is_nullable() {
        return Ok(());
    }
    if values.iter().any(|value| matches!(value, Literal::Null)) {
        return Err(format!(
            "NULL is not valid for required equality column `{}`",
            column.name()
        ));
    }
    Ok(())
}

fn parse_time_literal_to_micros(value: &str) -> Result<i64, String> {
    use chrono::{NaiveTime, Timelike};

    let time = NaiveTime::parse_from_str(value.trim(), "%H:%M:%S%.f")
        .or_else(|_| NaiveTime::parse_from_str(value.trim(), "%H:%M:%S"))
        .map_err(|e| format!("invalid time literal `{value}`: {e}"))?;
    Ok(i64::from(time.num_seconds_from_midnight()) * 1_000_000
        + i64::from(time.nanosecond() / 1_000))
}

fn scale_i128_decimal(value: i128, scale: i8) -> Result<i128, String> {
    if scale < 0 {
        return Err(format!("negative DECIMAL scale {scale} is not supported"));
    }
    let factor = 10_i128
        .checked_pow(scale as u32)
        .ok_or_else(|| format!("DECIMAL scale {scale} is out of range"))?;
    value
        .checked_mul(factor)
        .ok_or_else(|| format!("DECIMAL literal {value} is out of range"))
}

fn parse_decimal_literal_to_i128(value: &str, scale: i8) -> Result<i128, String> {
    const I128_MIN_ABS: &str = "170141183460469231731687303715884105728";

    if scale < 0 {
        return Err(format!("negative DECIMAL scale {scale} is not supported"));
    }
    let trimmed = value.trim();
    let (negative, raw) = if let Some(raw) = trimmed.strip_prefix('-') {
        (true, raw)
    } else if let Some(raw) = trimmed.strip_prefix('+') {
        (false, raw)
    } else {
        (false, trimmed)
    };
    let (whole, fraction) = raw.split_once('.').unwrap_or((raw, ""));
    if fraction.len() > scale as usize {
        return Err(format!(
            "DECIMAL literal `{value}` has more than {scale} fractional digits"
        ));
    }
    let padded_fraction = format!("{fraction:0<width$}", width = scale as usize);
    let combined = format!("{whole}{padded_fraction}");
    let combined = combined.trim_start_matches('+');
    let mut parsed = if combined.is_empty() {
        0_i128
    } else if negative && scale == 0 && combined == I128_MIN_ABS {
        i128::MIN
    } else {
        combined
            .parse::<i128>()
            .map_err(|_| format!("DECIMAL literal `{value}` is out of range"))?
    };
    if negative && parsed != i128::MIN {
        parsed = -parsed;
    }
    Ok(parsed)
}

#[cfg(test)]
pub(in crate::query_execution) mod tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use arrow::datatypes::{DataType, Field, Schema as ArrowSchema, TimeUnit};
    use bytes::Bytes;
    use novarocks_connector_api::connector::{ConnectorRequestContext, ConnectorTableMetadata};
    use novarocks_connector_types::{
        ConnectorInstanceId, ConnectorTableColumnPlanningFact, ConnectorTableColumnRole,
        ConnectorTableColumnSemanticKind, ConnectorTableColumnVisibility,
        ConnectorTableDefinitionFacts, ConnectorTableHandle, ConnectorTableIdentity,
        ConnectorTablePlanningFacts,
    };

    use novarocks_sql::semantic::Literal;

    fn parsed_rows(sql: &str) -> Vec<Vec<novarocks_sql_parser::ast::Expr>> {
        let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
        let novarocks_sql_parser::ast::SetExpr::Values(values) = query.body.as_ref() else {
            panic!("VALUES");
        };
        values
            .rows
            .iter()
            .map(|row| {
                let cells = novarocks_sql_parser::ast::ValuesRowCells::new(row);
                assert!(!cells.has_named_fields());
                cells.iter().cloned().collect()
            })
            .collect()
    }

    fn assert_sink_rows(
        query: &novarocks_sql_parser::ast::Query,
        expected: &[Vec<novarocks_sql_parser::ast::Expr>],
    ) {
        let actual = sink_values(query);
        assert_eq!(actual.rows.len(), expected.len());
        for (row, expected) in actual.rows.iter().zip(expected) {
            let cells = novarocks_sql_parser::ast::ValuesRowCells::new(row);
            assert!(!cells.has_named_fields());
            assert_eq!(cells.len(), expected.len());
            for (actual, expected) in cells.iter().zip(expected) {
                assert_eq!(actual, expected);
            }
        }
    }

    fn sink_values(query: &novarocks_sql_parser::ast::Query) -> &novarocks_sql_parser::ast::Values {
        let novarocks_sql_parser::ast::SetExpr::Select(select) = query.body.as_ref() else {
            panic!("SELECT");
        };
        let Some(novarocks_sql_parser::ast::Relation::Aliased(alias)) = &select.from else {
            panic!("VALUES alias");
        };
        let novarocks_sql_parser::ast::Relation::TableSubquery(node) = alias.relation.as_ref()
        else {
            panic!("derived VALUES");
        };
        let subquery = &node.query;
        assert_eq!(alias.alias.value, "__nr_eqdel");
        assert!(alias.alias.quoted);
        assert!(
            alias
                .column_names
                .as_ref()
                .expect("VALUES columns")
                .iter()
                .all(|column| column.quoted)
        );
        let novarocks_sql_parser::ast::SetExpr::Values(values) = subquery.body.as_ref() else {
            panic!("VALUES");
        };
        values
    }

    fn request_context() -> ConnectorRequestContext {
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(60),
            novarocks_connector_api::connector::ConnectorStopOwner::new().view(),
            64 * 1_024,
            64 * 1_024,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .expect("request context")
    }

    /// A neutral `ConnectorTableMetadata` shaped the way the Iceberg provider
    /// reports one: the full physical Arrow schema plus per-column planning
    /// facts, where `write_input` carries the provider-signed DML write
    /// type for the columns whose write encoding differs from the read one.
    fn loaded_table(
        fields: Vec<(Field, Option<DataType>)>,
        declarations: Vec<novarocks_catalog_types::schema::SqlType>,
    ) -> ConnectorTableMetadata {
        assert_eq!(fields.len(), declarations.len());
        let bindings: Vec<novarocks_scalar_types::FunctionValueType> = fields
            .iter()
            .zip(&declarations)
            .map(|((field, _), declaration)| {
                novarocks_scalar_types::FunctionValueType::try_from_typed_binding(
                    novarocks_sql::execution_value_type::execution_value_type_from_declaration(
                        declaration,
                        field.data_type(),
                        field.is_nullable(),
                        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
                    )
                    .unwrap(),
                )
                .unwrap()
            })
            .collect();
        let instance_id = ConnectorInstanceId::parse("ice").expect("instance ID");
        let schema = Arc::new(ArrowSchema::new(
            fields
                .iter()
                .map(|(field, _)| field.clone())
                .collect::<Vec<_>>(),
        ));
        let column_facts = fields
            .iter()
            .enumerate()
            .map(|(ordinal, (field, write_target_type))| {
                ConnectorTableColumnPlanningFact::new(
                    u32::try_from(ordinal).expect("ordinal"),
                    ConnectorTableColumnVisibility::Sql,
                    ConnectorTableColumnSemanticKind::None,
                    ConnectorTableColumnRole::Ordinary,
                )
                .with_write_input(write_target_type.as_ref().map(|target| {
                    novarocks_connector_types::ConnectorWriteFieldRequest::try_new_typed(
                        field.clone().with_data_type(target.clone()),
                        bindings[ordinal].clone(),
                    )
                    .unwrap()
                }))
            })
            .collect();
        let planning_facts = ConnectorTablePlanningFacts::try_new(
            &schema,
            column_facts,
            Vec::new(),
            Vec::new(),
            Vec::new(),
            request_context().max_total_payload_bytes(),
        )
        .expect("planning facts");
        crate::connector::schema_creation::declared_test_metadata(
            novarocks_connector_api::connector::ConnectorTableMetadataHeader {
                identity: ConnectorTableIdentity {
                    instance_id: instance_id.clone(),
                    namespace: Arc::from("db"),
                    table: Arc::from("t"),
                },
                planning_facts,
                definition_facts: ConnectorTableDefinitionFacts::empty(),
                version: None,
                statistics_data_version: None,
                table: ConnectorTableHandle::try_new(instance_id, Bytes::from_static(b"table"))
                    .expect("table handle"),
            },
            schema,
            bindings,
        )
    }

    #[test]
    fn equality_delete_keys_reject_historical_read_authority() {
        let mut metadata = plain_table();
        let schema = Arc::new(metadata.schema().clone());
        metadata.planning_facts = ConnectorTablePlanningFacts::try_new_snapshot_source(
            &schema,
            metadata.planning_facts.column_facts().to_vec(),
            vec![],
            vec![],
            request_context().max_total_payload_bytes(),
        )
        .unwrap();
        let error = super::resolve_equality_delete_key_columns(&metadata, &["id".to_string()], &[])
            .unwrap_err();
        assert!(error.contains("no current write authority"));
    }

    /// `id INT NOT NULL`, `category STRING NULL`, `amount BIGINT NULL`.
    fn plain_table() -> ConnectorTableMetadata {
        loaded_table(
            vec![
                (Field::new("id", DataType::Int32, false), None),
                (Field::new("category", DataType::Utf8, true), None),
                (Field::new("amount", DataType::Int64, true), None),
            ],
            vec![
                novarocks_catalog_types::schema::SqlType::Int,
                novarocks_catalog_types::schema::SqlType::String,
                novarocks_catalog_types::schema::SqlType::BigInt,
            ],
        )
    }

    #[test]
    fn equality_delete_key_columns_project_the_declared_columns_from_connector_metadata() {
        let table = plain_table();
        let columns = vec!["id".to_string(), "category".to_string()];
        let rows = vec![
            vec![Literal::Int(2), Literal::String("B".to_string())],
            vec![Literal::Int(4), Literal::Null],
        ];

        let delete_columns =
            super::equality_delete_key_columns(&table, &columns, &rows).expect("columns");

        // Name, Arrow write type and nullability, in declaration order. The
        // Iceberg field ID the predecessor also returned had no production
        // reader: the writer's own columns are rebuilt inside the provider from
        // the signed field bindings and the frozen schema.
        assert_eq!(
            delete_columns,
            vec![
                Field::new("id", DataType::Int32, false),
                Field::new("category", DataType::Utf8, true),
            ]
        );
    }

    #[test]
    fn equality_delete_key_columns_preserve_signed_narrow_domains_and_reject_overflow() {
        for (data_type, minimum, maximum, below, above) in [
            (DataType::Int8, -128, 127, -129, 128),
            (DataType::Int16, -32768, 32767, -32769, 32768),
        ] {
            let field = Field::new("n", data_type, true);
            let declaration = if field.data_type() == &DataType::Int8 {
                novarocks_catalog_types::schema::SqlType::TinyInt
            } else {
                novarocks_catalog_types::schema::SqlType::SmallInt
            };
            let table = loaded_table(vec![(field.clone(), None)], vec![declaration]);
            let names = vec!["n".to_string()];
            let rows = vec![
                vec![Literal::Int(minimum)],
                vec![Literal::String(format!(" {maximum} "))],
                vec![Literal::Null],
            ];
            assert_eq!(
                super::equality_delete_key_columns(&table, &names, &rows).expect("narrow keys"),
                vec![field]
            );
            for value in [
                Literal::Int(below),
                Literal::String(above.to_string()),
                Literal::Float(1.0),
            ] {
                let error = super::equality_delete_key_columns(&table, &names, &[vec![value]])
                    .expect_err("invalid narrow key");
                assert!(error.contains("out of range"), "{error}");
            }
        }
    }

    #[test]
    fn equality_delete_key_columns_reject_a_variant_key_column() {
        // The formal read declaration is Variant; external shredding and the
        // writer's storage representation are separate provider facts.
        let table = loaded_table(
            vec![
                (Field::new("id", DataType::Int32, false), None),
                (
                    Field::new("payload", DataType::LargeBinary, true),
                    Some(DataType::LargeBinary),
                ),
            ],
            vec![
                novarocks_catalog_types::schema::SqlType::Int,
                novarocks_catalog_types::schema::SqlType::Variant,
            ],
        );
        let columns = vec!["payload".to_string()];
        let rows = vec![vec![Literal::Null]];

        let err = super::equality_delete_key_columns(&table, &columns, &rows)
            .expect_err("variant equality key must be rejected");

        assert!(
            err.contains("variant columns cannot be equality-delete keys"),
            "{err}"
        );
    }

    #[test]
    fn equality_delete_key_columns_reject_an_unsupported_key_type() {
        let table = loaded_table(
            vec![(
                Field::new(
                    "tags",
                    DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                    true,
                ),
                None,
            )],
            vec![novarocks_catalog_types::schema::SqlType::Array(Box::new(
                novarocks_catalog_types::schema::SqlType::String,
            ))],
        );
        let columns = vec!["tags".to_string()];
        let rows = vec![vec![Literal::Null]];

        let err = super::equality_delete_key_columns(&table, &columns, &rows)
            .expect_err("non-scalar equality key must be rejected");

        assert!(
            err.starts_with("ADD EQUALITY DELETE does not yet support equality column `tags`"),
            "{err}"
        );
    }

    /// The literal rejections the discarded Arrow array builder produced must
    /// still be produced, now without building any array.
    #[test]
    fn equality_delete_key_columns_reject_the_literals_the_array_builder_rejected() {
        let table = plain_table();

        let out_of_range = super::equality_delete_key_columns(
            &table,
            &["id".to_string()],
            &[vec![Literal::Int(i64::from(i32::MAX) + 1)]],
        )
        .expect_err("out-of-range INT literal must be rejected");
        assert_eq!(
            out_of_range,
            "literal 2147483648 is out of range for INT equality column `id`"
        );

        let wrong_type = super::equality_delete_key_columns(
            &table,
            &["category".to_string()],
            &[vec![Literal::Bool(true)]],
        )
        .expect_err("boolean literal must be rejected for a STRING key");
        assert_eq!(
            wrong_type,
            "literal Bool(true) is not valid for STRING equality column `category`"
        );

        let required_null =
            super::equality_delete_key_columns(&table, &["id".to_string()], &[vec![Literal::Null]])
                .expect_err("NULL must be rejected for a required key");
        assert_eq!(
            required_null,
            "NULL is not valid for required equality column `id`"
        );

        let unknown = super::equality_delete_key_columns(
            &table,
            &["absent".to_string()],
            &[vec![Literal::Int(1)]],
        )
        .expect_err("unknown column must be rejected");
        assert_eq!(unknown, "column `absent` not found in iceberg table schema");

        let duplicate = super::equality_delete_key_columns(
            &table,
            &["id".to_string(), "ID".to_string()],
            &[vec![Literal::Int(1), Literal::Int(1)]],
        )
        .expect_err("duplicate column must be rejected");
        assert_eq!(
            duplicate,
            "ADD EQUALITY DELETE has duplicate equality column `ID`"
        );

        let arity = super::equality_delete_key_columns(
            &table,
            &["id".to_string()],
            &[vec![Literal::Int(1), Literal::Int(2)]],
        )
        .expect_err("row arity mismatch must be rejected");
        assert_eq!(arity, "ADD EQUALITY DELETE row has 2 values, expected 1");

        let no_columns = super::equality_delete_key_columns(&table, &[], &[])
            .expect_err("empty column list must be rejected");
        assert_eq!(
            no_columns,
            "ADD EQUALITY DELETE requires at least one equality column"
        );
    }

    /// A `timestamptz` key column reads as a UTC-stamped Arrow timestamp. The
    /// predecessor flattened the zone away when it derived the Arrow type from
    /// the Iceberg primitive; the neutral schema keeps it, so the validator has
    /// to accept either spelling.
    #[test]
    fn equality_delete_key_columns_accept_a_zone_stamped_microsecond_timestamp() {
        let table = loaded_table(
            vec![(
                Field::new(
                    "event_at",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
                    true,
                ),
                None,
            )],
            vec![novarocks_catalog_types::schema::SqlType::DateTime],
        );

        let delete_columns = super::equality_delete_key_columns(
            &table,
            &["event_at".to_string()],
            &[vec![Literal::String("2024-01-02 03:04:05".to_string())]],
        )
        .expect("zone-stamped timestamp key");
        assert_eq!(delete_columns.len(), 1);

        let err = super::equality_delete_key_columns(
            &table,
            &["event_at".to_string()],
            &[vec![Literal::Int(7)]],
        )
        .expect_err("integer literal must be rejected for a TIMESTAMP key");
        assert_eq!(
            err,
            "literal Int(7) is not valid for TIMESTAMP equality column `event_at`"
        );
    }

    #[test]
    fn build_equality_delete_sink_query_projects_typed_values() {
        use novarocks_sql_parser::ast::{SelectItem, SetExpr, SyntaxEq};
        use novarocks_sql_parser::parser::parse_expression;

        let table = plain_table();
        let columns = vec!["id".to_string(), "category".to_string()];
        let rows = vec![
            vec![Literal::Int(2), Literal::String("B".to_string())],
            vec![Literal::Int(4), Literal::Null],
        ];
        let delete_columns =
            super::equality_delete_key_columns(&table, &columns, &rows).expect("columns");

        let fields =
            super::equality_delete_input_fields(&table, &delete_columns).expect("complete keys");
        assert_eq!(
            fields[0].execution_type(),
            table.execution_schema().bindings().first()
        );
        assert_eq!(
            fields[1].execution_type(),
            table.execution_schema().bindings().get(1)
        );
        let raw_rows = parsed_rows("VALUES (2, 'B'), (4, NULL)");
        let query = super::build_equality_delete_sink_query(&fields, &raw_rows).expect("query");
        assert_sink_rows(&query, &raw_rows);
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("SELECT");
        };
        let expected = [
            ("id", r#"CAST("__nr_eqdel"."id" AS INT)"#),
            ("category", r#"CAST("__nr_eqdel"."category" AS VARCHAR)"#),
        ];
        assert_eq!(select.projection.len(), expected.len());
        for (item, (name, cast_sql)) in select.projection.iter().zip(expected) {
            let SelectItem::SingleColumn(single_column) = item else {
                panic!("typed equality-key projection");
            };
            let alias = single_column.alias.as_ref().expect("equality key alias");
            assert!(alias.quoted);
            assert_eq!(alias.value, name);
            let expected_cast = parse_expression(cast_sql).expect("equality key cast");
            assert!(
                single_column.expression.syntax_eq(&expected_cast),
                "unexpected projection for {name}: {:?}",
                single_column.expression
            );
        }
    }
    #[cfg(novarocks_dev_controls)]
    pub(in crate::query_execution) fn assert_prepared_equality_delete_sink(
        sql: &str,
        statement: &Arc<novarocks_sql_parser::ast::TrinoTableExecute>,
        prepared: &super::PreparedEqualityDelete,
    ) {
        use novarocks_connector_types::ConnectorWriteFieldRequest;
        use novarocks_scalar_types::FunctionValueType;
        use novarocks_sql_parser::ast::{Expr, LiteralKind, SelectItem, SetExpr, SyntaxEq};

        assert!(Arc::ptr_eq(&prepared.statement, statement));
        assert_eq!(prepared.columns, ["key"]);
        let rows_argument = &statement.arguments[1];
        assert_eq!(rows_argument.name.as_ref().unwrap().value, "rows");
        let Expr::Array(original_rows) = &rows_argument.value else {
            panic!("original row carrier");
        };
        let original_spelling = ["9007199254740993.125", "-9007199254740993.125"];
        let rows = prepared.row_cells();
        assert_eq!(rows.len(), original_spelling.len());
        assert_eq!(rows.len(), original_rows.values.len());
        let expected_rows = rows
            .zip(&original_rows.values)
            .zip(original_spelling)
            .map(|((mut actual, original), raw)| {
                let Expr::Row(original) = original else {
                    panic!("original row")
                };
                assert_eq!(actual.len(), 1);
                let actual = actual.next().unwrap();
                assert!(std::ptr::eq(actual, &original.fields[0].expression));
                let Expr::Literal(literal) = actual else {
                    panic!("original decimal literal")
                };
                assert!(matches!(&literal.kind, LiteralKind::Decimal(value) if value == raw));
                let span = literal.span;
                assert_eq!(&sql[span.start()..span.end()], raw);
                vec![actual.clone()]
            })
            .collect::<Vec<_>>();
        let data_type = DataType::Decimal128(38, 3);
        let field = ConnectorWriteFieldRequest::try_new_typed(
            Field::new("key", data_type.clone(), true),
            FunctionValueType::new(data_type, true),
        )
        .unwrap();
        let query = super::equality_delete_sink_query_ast(&[field], prepared.row_cells()).unwrap();
        assert_sink_rows(&query, &expected_rows);
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("SELECT");
        };
        let [SelectItem::SingleColumn(column)] = select.projection.as_slice() else {
            panic!("sole equality-key projection");
        };
        let alias = column.alias.as_ref().expect("equality key alias");
        assert!(alias.quoted);
        assert_eq!(alias.value, "key");
        let expected_cast = novarocks_sql_parser::parser::parse_expression(
            r#"CAST("__nr_eqdel"."key" AS DECIMAL(38, 3))"#,
        )
        .unwrap();
        assert!(column.expression.syntax_eq(&expected_cast));
    }

    #[test]
    fn equality_delete_keeps_numeric_spelling_after_literal_admission() {
        for (source, scale) in [
            ("VALUES (9007199254740993.125)", 3),
            ("VALUES (-9007199254740993.125)", 3),
            ("VALUES (1e21)", 0),
        ] {
            let rows = parsed_rows(source);
            let data_type = DataType::Decimal128(38, scale);
            let field = Field::new("key", data_type.clone(), true);
            let values = rows[0]
                .iter()
                .map(super::lower_literal)
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            super::validate_equality_literals(&field, &values.iter().collect::<Vec<_>>()).unwrap();
            let fields = [
                novarocks_connector_types::ConnectorWriteFieldRequest::try_new_typed(
                    field,
                    novarocks_scalar_types::FunctionValueType::new(data_type, true),
                )
                .unwrap(),
            ];
            let query = super::build_equality_delete_sink_query(&fields, &rows).unwrap();
            assert_sink_rows(&query, &rows);
        }
    }

    #[test]
    fn equality_delete_binary_literal_adaptation_uses_latin1_bytes_and_original_span() {
        let text = novarocks_sql::literal::bytes_to_latin1_string(&[0, 0xff, b'\\', b'\'']);
        let span = novarocks_sql_parser::Span::new(9, 15);
        let value = novarocks_sql_parser::ast::Expr::Literal(novarocks_sql_parser::ast::Literal {
            kind: novarocks_sql_parser::ast::LiteralKind::String(text),
            span,
        });
        for data_type in [DataType::Binary, DataType::BinaryView] {
            let fields = [
                novarocks_connector_types::ConnectorWriteFieldRequest::try_new_typed(
                    Field::new("key", data_type.clone(), true),
                    novarocks_scalar_types::FunctionValueType::new(data_type.clone(), true),
                )
                .unwrap(),
            ];
            let query =
                super::build_equality_delete_sink_query(&fields, &[vec![value.clone()]]).unwrap();
            let novarocks_sql_parser::ast::Expr::Literal(literal) =
                novarocks_sql_parser::ast::ValuesRowCells::new(&sink_values(&query).rows[0])
                    .get(0)
                    .unwrap()
            else {
                panic!("hexadecimal binary value");
            };
            assert_eq!(
                literal.kind,
                novarocks_sql_parser::ast::LiteralKind::Binary(vec![0x00, 0xFF, 0x5C, 0x27])
            );
            assert_eq!(literal.span, span);
            let unsupported = novarocks_sql_parser::build::string("雪");
            let error = super::equality_delete_literal_ast(&unsupported, &data_type).unwrap_err();
            assert_eq!(error, "literal contains non-LATIN1 character: \"雪\"");
            assert!(super::ensure_supported_equality_key_type(&data_type, "key").is_err());
        }
    }

    #[test]
    fn equality_input_uses_signed_text_view_but_retains_fixed_storage_domain() {
        use novarocks_connector_types::ConnectorReadExecutionSchema;
        use novarocks_connector_types::ConnectorWriteFieldRequest;
        use novarocks_scalar_types::{FunctionValueType, ValueTypeStorageLifetime};

        for (storage, read, write, expected, literal) in [
            (
                DataType::Utf8,
                DataType::Utf8View,
                DataType::Utf8View,
                DataType::Utf8View,
                Literal::String("東京".to_owned()),
            ),
            (
                DataType::FixedSizeBinary(16),
                DataType::BinaryView,
                DataType::Binary,
                DataType::FixedSizeBinary(16),
                Literal::Null,
            ),
        ] {
            let field =
                Field::new("key", storage, true).with_metadata(std::collections::HashMap::from([
                    ("field-id".into(), "17".into()),
                ]));
            let schema = |field| Arc::new(ArrowSchema::new(vec![field]));
            let lifetime = ValueTypeStorageLifetime::pure();
            let declared = |field: Field| {
                let value = FunctionValueType::new(field.data_type().clone(), field.is_nullable());
                ConnectorReadExecutionSchema::try_new(
                    schema(field.with_metadata(arrow::datatypes::Metadata::default())),
                    Box::new([value]),
                    lifetime.clone(),
                )
                .unwrap()
            };
            let original = declared(field.clone());
            let execution = declared(field.clone().with_data_type(read));
            let signed = ConnectorWriteFieldRequest::try_new_typed(
                field.clone().with_data_type(write.clone()),
                FunctionValueType::new(write, true),
            )
            .unwrap()
            .with_storage_type(original.binding(0).unwrap().clone())
            .unwrap();
            let format = schema(field.clone());
            let context = request_context();
            let planning_facts = ConnectorTablePlanningFacts::try_new(
                &format,
                vec![
                    ConnectorTableColumnPlanningFact::new(
                        0,
                        ConnectorTableColumnVisibility::Sql,
                        ConnectorTableColumnSemanticKind::None,
                        ConnectorTableColumnRole::Ordinary,
                    )
                    .with_write_input(Some(signed)),
                ],
                Vec::new(),
                Vec::new(),
                Vec::new(),
                context.max_total_payload_bytes(),
            )
            .unwrap();
            let base = plain_table();
            let metadata =
                crate::connector::schema_creation::with_schema_creation(&context, |creation| {
                    ConnectorTableMetadata::try_new_with_read_projection(
                        novarocks_connector_api::connector::ConnectorTableMetadataHeader {
                            identity: base.identity,
                            planning_facts,
                            definition_facts: base.definition_facts,
                            version: None,
                            statistics_data_version: None,
                            table: base.table,
                        },
                        format,
                        execution,
                        Some(&original),
                        creation,
                        |_, _, _, _| Ok(false),
                    )
                })
                .unwrap();
            let rows = [vec![literal]];
            let input = super::resolve_equality_delete_input(&metadata, &["key".into()], &rows)
                .expect("original provider field and complete equality domain");
            assert_eq!(input.columns.as_slice(), std::slice::from_ref(&field));
            assert_eq!(
                input.fields[0].field(),
                &field.with_data_type(expected.clone())
            );
            assert_eq!(
                input.fields[0].execution_type(),
                Some(&FunctionValueType::new(expected.clone(), true)),
            );
            assert!(input.fields[0].storage_type().is_none());
            assert_eq!(
                input.validate(&rows).is_ok(),
                expected == DataType::Utf8View
            );
        }
    }

    /// Both production routes use these two stages. Resolving the complete
    /// provider input must not steal the later literal-admission decision.
    #[test]
    fn resolved_equality_input_defers_required_null_until_after_session_admission() {
        let metadata = plain_table();
        let rows = vec![vec![Literal::Null]];
        let input = super::resolve_equality_delete_input(&metadata, &["id".to_owned()], &rows)
            .expect("complete provider input precedes literal checks");
        assert_eq!(input.fields.len(), 1);
        assert_eq!(input.fields[0].field().name(), "id");
        assert_eq!(
            input.fields[0].execution_type(),
            metadata.execution_schema().bindings().first(),
        );
        let error = input
            .validate(&rows)
            .expect_err("required NULL after admission");
        assert_eq!(error, "NULL is not valid for required equality column `id`");
    }

    #[test]
    fn resolved_equality_input_keeps_the_same_complete_fields_through_validation() {
        let metadata = plain_table();
        let rows = vec![vec![Literal::Int(7), Literal::Null]];
        let input = super::resolve_equality_delete_input(
            &metadata,
            &["id".to_owned(), "category".to_owned()],
            &rows,
        )
        .expect("complete input");
        let before = input.fields.clone();
        let after = input.validate(&rows).expect("valid admitted input");
        assert_eq!(after.len(), 2);
        for (before, after) in before.iter().zip(&after) {
            assert_eq!(before.field(), after.field());
            assert_eq!(before.execution_type(), after.execution_type());
        }
        let raw_rows = parsed_rows("VALUES (7, NULL)");
        let query =
            super::build_equality_delete_sink_query(&after, &raw_rows).expect("same shape author");
        assert_sink_rows(&query, &raw_rows);
    }

    #[test]
    fn equality_session_admission_precedes_carrier_validation_and_keeps_original_failures() {
        use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
        use std::sync::atomic::{AtomicUsize, Ordering};
        for (declaration, domain) in [
            (
                novarocks_catalog_types::schema::SqlType::Uuid,
                novarocks_scalar_types::ValueLogicalType::Uuid,
            ),
            (
                novarocks_catalog_types::schema::SqlType::LargeInt,
                novarocks_scalar_types::ValueLogicalType::LargeInt,
            ),
        ] {
            for kind in [
                ConnectorErrorKind::Unsupported,
                ConnectorErrorKind::ResourceExhausted,
                ConnectorErrorKind::Cancelled,
                ConnectorErrorKind::DeadlineExceeded,
            ] {
                let metadata = loaded_table(
                    vec![(Field::new("k", DataType::FixedSizeBinary(16), true), None)],
                    vec![declaration.clone()],
                );
                let calls = AtomicUsize::new(0);
                let refusal = ConnectorError::new(kind, "original equality session refusal");
                let error = super::prepare_equality_delete_input::<()>(
                    &metadata,
                    &["k".to_owned()],
                    &[vec![Literal::Null]],
                    |fields| {
                        calls.fetch_add(1, Ordering::SeqCst);
                        assert_eq!(fields.len(), 1);
                        assert_eq!(fields[0].execution_type().unwrap().logical_type(), domain);
                        assert_eq!(
                            fields[0].field().data_type(),
                            &DataType::FixedSizeBinary(16)
                        );
                        Err(refusal.to_string())
                    },
                )
                .unwrap_err();
                assert_eq!(error, refusal.to_string());
                assert_eq!(calls.load(Ordering::SeqCst), 1);
            }
        }
    }

    #[test]
    fn equality_fixed_binary_is_not_reclassified_as_uuid_and_unused_session_is_released() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct Session(Arc<AtomicUsize>);
        impl Drop for Session {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let metadata = loaded_table(
            vec![(Field::new("k", DataType::FixedSizeBinary(16), true), None)],
            vec![novarocks_catalog_types::schema::SqlType::LargeInt],
        );
        let released = Arc::new(AtomicUsize::new(0));
        let result = super::prepare_equality_delete_input(
            &metadata,
            &["k".to_owned()],
            &[vec![Literal::Null]],
            |fields| {
                assert_eq!(
                    fields[0].execution_type().unwrap().logical_type(),
                    novarocks_scalar_types::ValueLogicalType::LargeInt
                );
                Ok(Session(Arc::clone(&released)))
            },
        );
        // The provider accepted ordinary fixed data. Its existing coordinator
        // literal-carrier restriction still applies after session admission.
        assert!(result.err().unwrap().contains("FixedSizeBinary(16)"));
        assert_eq!(released.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn equality_session_admits_only_the_selected_id_on_a_uuid_table_and_retains_one_owner() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let metadata = loaded_table(
            vec![
                (Field::new("id", DataType::Int32, false), None),
                (
                    Field::new("uuid_column", DataType::FixedSizeBinary(16), true),
                    None,
                ),
            ],
            vec![
                novarocks_catalog_types::schema::SqlType::Int,
                novarocks_catalog_types::schema::SqlType::Uuid,
            ],
        );
        let calls = AtomicUsize::new(0);
        let original_session = Arc::new(());
        let (fields, session) = super::prepare_equality_delete_input(
            &metadata,
            &["id".to_owned()],
            &[vec![Literal::Int(7)]],
            |fields| {
                calls.fetch_add(1, Ordering::SeqCst);
                assert_eq!(fields.len(), 1);
                assert_eq!(fields[0].field().name(), "id");
                assert_eq!(
                    fields[0].execution_type(),
                    metadata.execution_schema().bindings().first()
                );
                Ok(Arc::clone(&original_session))
            },
        )
        .expect("the selected id does not write the table's uuid column");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(Arc::ptr_eq(&session, &original_session));
        let raw_rows = parsed_rows("VALUES (7)");
        let query = super::build_equality_delete_sink_query(&fields, &raw_rows).unwrap();
        assert_sink_rows(&query, &raw_rows);
    }
}
