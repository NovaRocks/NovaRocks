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

//! Project the bound column and property operations onto catalog mutations.
use crate::{
    command::PreparedIcebergTableMutation,
    ref_flow::PreparedRefMutation,
    statement::{ColumnPath, connector_schema_path},
};
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::{
    ConnectorColumnPosition, ConnectorError, ConnectorErrorKind, ConnectorPropertyChange,
    ConnectorSchemaChange, DdlPropertyValue,
};
use novarocks_query::{
    api::CommandError,
    protocol_delivery::QuerySessionOutput as StatementResult,
    session_error::QueryServiceError,
    sql::{
        table_operation::declaration_mismatch as invariant,
        table_procedure::{
            BoundProcedureArgument, BoundProcedureValue, BoundTableProcedure,
            ProcedureArgumentDefault, TableProcedureKind, invalid_procedure_argument,
        },
    },
};
use novarocks_scalar_types::PureCompileControl;
use novarocks_sql_parser::Span;
use std::sync::Arc;
pub enum PreparedTableProcedureMutation {
    Table(PreparedIcebergTableMutation),
    Reference(PreparedRefMutation),
}

impl PreparedTableProcedureMutation {
    pub fn execute(
        self,
        connector: &ConnectorRequestContext,
    ) -> Result<StatementResult, CommandError> {
        match self {
            Self::Table(mutation) => mutation.execute(connector),
            Self::Reference(mutation) => mutation.execute(connector),
        }
    }
}

pub fn project_schema_change(
    source: &str,
    span: Span,
    bound: BoundTableProcedure<'_>,
) -> Result<ConnectorSchemaChange, QueryServiceError> {
    let kind = bound.declaration().kind();
    let mut arguments = bound.into_arguments();
    let mut next_text = || match arguments.next().map(|(_, argument)| argument) {
        Some(BoundProcedureArgument::Present {
            value: BoundProcedureValue::Value(DdlPropertyValue::Varchar(text)),
            span: argument_span,
        }) => Ok(Some((text, argument_span.unwrap_or(span)))),
        Some(BoundProcedureArgument::Omitted | BoundProcedureArgument::ExplicitDefault(_)) => {
            Ok(None)
        }
        _ => Err(invariant()),
    };
    let invalid = |location, message: &str| invalid_procedure_argument(source, location, message);
    let (column, column_span) = next_text()?.ok_or_else(|| invalid(span, "Column is required"))?;
    let path = ColumnPath::parse(&column).map_err(|error| invalid(column_span, &error))?;
    let path = connector_schema_path(path);
    if kind == TableProcedureKind::SetColumnNotNull {
        return Ok(ConnectorSchemaChange::SetColumnNullability {
            path,
            nullable: false,
        });
    }

    let (position, position_span) =
        next_text()?.ok_or_else(|| invalid(span, "Position is required"))?;
    let reference = next_text()?;
    let position = match (position.to_ascii_uppercase().as_str(), reference) {
        ("FIRST", None) => ConnectorColumnPosition::First,
        ("FIRST", Some((_, reference_span))) => {
            return Err(invalid(
                reference_span,
                "FIRST does not take a reference column",
            ));
        }
        (order @ ("AFTER" | "BEFORE"), Some((reference, reference_span))) => {
            let reference =
                ColumnPath::parse(&reference).map_err(|error| invalid(reference_span, &error))?;
            // The existing schema mutation selects the reference leaf in the
            // moved column's parent. The authored path is validated first.
            let column = Arc::from(reference.last().ok_or_else(invariant)?);
            if order == "AFTER" {
                ConnectorColumnPosition::After { column }
            } else {
                ConnectorColumnPosition::Before { column }
            }
        }
        ("AFTER" | "BEFORE", None) => {
            return Err(invalid(span, "AFTER and BEFORE require a reference column"));
        }
        _ => {
            return Err(invalid(
                position_span,
                "Position must be FIRST, AFTER, or BEFORE",
            ));
        }
    };
    Ok(ConnectorSchemaChange::ReorderColumn { path, position })
}

pub fn project_property_unsets(
    source: &str,
    span: Span,
    bound: BoundTableProcedure<'_>,
    control: &dyn PureCompileControl,
    prepare: impl FnOnce(&[String], bool) -> Result<Vec<ConnectorPropertyChange>, ConnectorError>,
) -> Result<Vec<ConnectorPropertyChange>, QueryServiceError> {
    let mut arguments = bound.into_arguments();
    let Some((
        _,
        BoundProcedureArgument::Present {
            value: BoundProcedureValue::Value(DdlPropertyValue::ArrayVarchar(keys)),
            span: key_span,
        },
    )) = arguments.next()
    else {
        return Err(invalid_procedure_argument(
            source,
            span,
            "A keys array is required",
        ));
    };
    let key_span = key_span.unwrap_or(span);
    if keys.is_empty() {
        return Err(invalid_procedure_argument(
            source,
            key_span,
            "Keys must not be empty",
        ));
    }
    let mut non_null_keys = Vec::with_capacity(keys.len());
    for key in keys {
        control
            .checkpoint(novarocks_scalar_types::CompilePhase::Validate, 1)
            .map_err(QueryServiceError::from_compile_control)?;
        non_null_keys.push(key.ok_or_else(|| {
            invalid_procedure_argument(source, key_span, "Keys must not contain NULL")
        })?);
    }
    let Some((slot, argument)) = arguments.next() else {
        return Err(invariant());
    };
    let if_exists = match argument {
        BoundProcedureArgument::Present {
            value: BoundProcedureValue::Value(DdlPropertyValue::Boolean(value)),
            ..
        } => value,
        BoundProcedureArgument::Omitted | BoundProcedureArgument::ExplicitDefault(_) => {
            let Some(ProcedureArgumentDefault::Boolean(value)) = slot.default else {
                return Err(invariant());
            };
            value
        }
        BoundProcedureArgument::Present {
            span: argument_span,
            ..
        } => {
            return Err(invalid_procedure_argument(
                source,
                argument_span.unwrap_or(span),
                "If_exists requires a non-null BOOLEAN",
            ));
        }
    };
    prepare(&non_null_keys, if_exists).map_err(|error| {
        if error.kind() == ConnectorErrorKind::InvalidRequest {
            invalid_procedure_argument(source, key_span, error.to_string())
        } else {
            QueryServiceError::from_failure_cause(novarocks_failure_types::SharedFailureCause::new(
                error,
            ))
        }
    })
}

mod dispatch;
pub use dispatch::CatalogProcedures;
