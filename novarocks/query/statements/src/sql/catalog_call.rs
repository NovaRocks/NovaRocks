// SPDX-License-Identifier: Apache-2.0

//! Catalog procedures bind against their declarations and evaluate constants
//! in SQL order. Connector procedures use the original statement's pinned
//! catalog and check access before argument evaluation.

use super::maintenance_call::{bind_call_arguments, evaluate_varchar};
use super::property_evaluation::{DdlPropertyConstantPort, evaluate_required_property_value};
use super::table_procedure::invalid_procedure_argument;
use super::trino_admission::{procedure_call_failed, procedure_not_registered};
use crate::session_error::QueryServiceError;
use novarocks_connector_api::connector::{ConnectorProcedure, ConnectorSystemRoutine as Routine};
use novarocks_connector_types::{DdlPropertyType, DdlPropertyValue};
use novarocks_scalar_types::PureCompileControl;
use novarocks_sql::{
    analyze_error::AnalyzeError,
    semantic::{CatalogSqlCommand, ObjectName},
};
use novarocks_sql_parser::{
    Span,
    ast::{self, Expr, TrinoCall},
};

#[derive(Clone, Copy, Debug)]
pub(super) enum CatalogProcedure {
    Register,
    Unregister,
}

pub(crate) fn system_procedure<'a>(
    name: &'a ast::ObjectName,
    catalog: Option<&str>,
    schema: Option<&str>,
) -> Option<(String, &'a str)> {
    let (catalog, schema, procedure) = match name.parts.as_slice() {
        [catalog, schema, procedure] => (catalog.value.as_str(), schema.value.as_str(), procedure),
        [schema, procedure] => (catalog?, schema.value.as_str(), procedure),
        [procedure] => (catalog?, schema?, procedure),
        _ => return None,
    };
    if !schema.eq_ignore_ascii_case("system") || catalog.eq_ignore_ascii_case("system") {
        return None;
    }
    Some((catalog.to_lowercase(), procedure.value.as_str()))
}

/// The pinned catalog supplies the signature. The same SQL name can have
/// different arguments in two installations.
pub(crate) fn registered_procedure(name: &str, routines: &[Routine]) -> Option<Routine> {
    routines.iter().copied().find(|signature| match signature {
        Routine::Query => false,
        Routine::Execute => name.eq_ignore_ascii_case("execute"),
        Routine::FlushMetadataCache | Routine::ScopedFlushMetadataCache => {
            name.eq_ignore_ascii_case("flush_metadata_cache")
        }
    })
}

/// Called after ExecuteProcedure on the original statement. Bind every name
/// before evaluating expressions, then evaluate in the order written.
pub(crate) fn bind_connector_procedure(
    source: &str,
    call: TrinoCall,
    routine: Routine,
    constants: &mut impl DdlPropertyConstantPort,
    control: &dyn PureCompileControl,
) -> Result<ConnectorProcedure, QueryServiceError> {
    let invalid = |span, message: &str| {
        QueryServiceError::from_user_error(
            AnalyzeError::invalid_argument(message, span).to_user_error(Some(source)),
        )
    };
    let span = call.span;
    match routine {
        Routine::Query => Err(procedure_not_registered(&call.name)),
        Routine::Execute => {
            let arguments = bind_call_arguments(call, &["QUERY"], 1, |span, _| {
                invalid(
                    span,
                    "Procedure execute requires exactly one QUERY argument",
                )
            })?;
            let [(_, expression)] = arguments.as_slice() else {
                return Err(super::table_operation::declaration_mismatch());
            };
            let text = evaluate_varchar(expression, constants, |_| {
                invalid(
                    expression.span(),
                    "Procedure QUERY must be a constant VARCHAR",
                )
            })?;
            let sql = super::maintenance_call::utf8(&text)?
                .ok_or_else(|| invalid(expression.span(), "Procedure QUERY cannot be null"))?;
            Ok(ConnectorProcedure::Execute(sql.to_owned()))
        }
        Routine::FlushMetadataCache => {
            if !call.arguments.is_empty() {
                return Err(invalid(
                    span,
                    "Procedure flush_metadata_cache takes no arguments",
                ));
            }
            Ok(ConnectorProcedure::FlushMetadataCache)
        }
        Routine::ScopedFlushMetadataCache => {
            const NAMES: [&str; 4] = [
                "SCHEMA_NAME",
                "TABLE_NAME",
                "PARTITION_COLUMNS",
                "PARTITION_VALUES",
            ];
            if call
                .arguments
                .iter()
                .any(|argument| argument.name.is_none())
            {
                return Err(invalid(
                    span,
                    "Only named arguments are allowed for this procedure",
                ));
            }
            let arguments = bind_call_arguments(call, &NAMES, 0, |span, _| {
                invalid(span, "Unknown or duplicate flush_metadata_cache argument")
            })?;
            let mut slots = [const { DdlPropertyValue::Null }; NAMES.len()];
            for (index, expression) in arguments {
                let (target, expected) = match index {
                    0 | 1 => (DdlPropertyType::Varchar, "VARCHAR"),
                    _ => (DdlPropertyType::ArrayVarchar, "ARRAY(VARCHAR)"),
                };
                slots[index] = evaluate_required_property_value(
                    &expression,
                    target,
                    constants,
                    control,
                    |_, cause| {
                        if let Some(cause) = cause {
                            return QueryServiceError::from_failure_cause(cause);
                        }
                        QueryServiceError::from_user_error(
                            AnalyzeError::type_mismatch(
                                format!("{} must be a constant {expected}", NAMES[index]),
                                expression.span(),
                            )
                            .to_user_error(Some(source)),
                        )
                    },
                )?;
            }
            flush_scope(source, span, slots)
        }
    }
}

fn flush_scope(
    source: &str,
    span: Span,
    [schema, table, columns, values]: [DdlPropertyValue; 4],
) -> Result<ConnectorProcedure, QueryServiceError> {
    use DdlPropertyValue::{ArrayVarchar, Null, Varchar};

    let array = |value| match value {
        Null => Ok(Vec::new()),
        ArrayVarchar(items) => Ok(items),
        _ => Err(super::table_operation::declaration_mismatch()),
    };
    let columns = array(columns)?;
    let values = array(values)?;
    if columns.len() != values.len() {
        // Trino 484 raises a failed procedure call for this checkState.
        return Err(procedure_call_failed(
            "Partition columns and values must have the same length",
        ));
    }
    let strings = |items: Vec<Option<String>>| {
        items
            .into_iter()
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| {
                procedure_call_failed("Partition columns and values cannot contain null elements")
            })
    };
    match (schema, table) {
        (Null, Null) if columns.is_empty() => Ok(ConnectorProcedure::FlushMetadataCache),
        (Varchar(schema), Varchar(table)) if columns.is_empty() => {
            Ok(ConnectorProcedure::FlushTableMetadataCache { schema, table })
        }
        (Varchar(schema), Varchar(table)) => Ok(ConnectorProcedure::FlushPartitionMetadataCache {
            schema,
            table,
            columns: strings(columns)?,
            values: strings(values)?,
        }),
        _ => Err(invalid_procedure_argument(
            source,
            span,
            "Specify both schema_name and table_name for a table or partition flush",
        )),
    }
}

impl CatalogProcedure {
    pub(super) fn resolve(procedure: &str) -> Option<Self> {
        if procedure.eq_ignore_ascii_case("register_table") {
            Some(Self::Register)
        } else if procedure.eq_ignore_ascii_case("unregister_table") {
            Some(Self::Unregister)
        } else {
            None
        }
    }
}

/// Unlike catalog mutations, this procedure executes on the original
/// maintenance lease. Argument order is fixed before constant evaluation.
#[derive(Debug)]
pub struct RollbackCall {
    pub(crate) catalog: String,
    arguments: Vec<(usize, Expr)>,
}

impl RollbackCall {
    pub(super) fn bind(
        source: &str,
        catalog: String,
        call: TrinoCall,
    ) -> Result<Self, QueryServiceError> {
        let arguments = bind_call_arguments(
            call,
            &["SCHEMA", "TABLE", "SNAPSHOT_ID"],
            3,
            |span, message| {
                QueryServiceError::from_user_error(
                    AnalyzeError::invalid_argument(message, span).to_user_error(Some(source)),
                )
            },
        )?;
        Ok(Self { catalog, arguments })
    }

    pub(crate) fn evaluate(
        self,
        source: &str,
        constants: &mut dyn DdlPropertyConstantPort,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<(ObjectName, i64), QueryServiceError> {
        use novarocks_connector_types::{DdlPropertyType as T, DdlPropertyValue as V};
        let mut values = [V::Null, V::Null, V::Null];
        for (index, expression) in self.arguments {
            let ty = [T::Varchar, T::Varchar, T::Bigint][index];
            let value = super::property_evaluation::evaluate_required_property_value(
                &expression,
                ty,
                constants,
                control,
                |message, cause| {
                    let error = AnalyzeError::type_mismatch(message, expression.span())
                        .to_user_error(Some(source));
                    match cause {
                        Some(cause) => QueryServiceError::from_user_error_with_cause(error, cause),
                        None => QueryServiceError::from_user_error(error),
                    }
                },
            )?;
            if value == V::Null {
                let name = ["schema", "table", "snapshot_id"][index];
                return Err(invalid_procedure_argument(
                    source,
                    expression.span(),
                    format!("{name} cannot be null"),
                ));
            }
            values[index] = value;
        }
        let [
            V::Varchar(schema),
            V::Varchar(table),
            V::Bigint(snapshot_id),
        ] = values
        else {
            return Err(super::table_operation::declaration_mismatch());
        };
        Ok((
            ObjectName {
                parts: vec![self.catalog, schema.to_lowercase(), table.to_lowercase()],
            },
            snapshot_id,
        ))
    }
}

const ARGUMENTS: [&str; 5] = [
    "SCHEMA_NAME",
    "TABLE_NAME",
    "TABLE_LOCATION",
    "METADATA_FILE_NAME",
    "METADATA_LOCATION",
];

#[derive(Debug)]
pub struct CatalogCall {
    catalog: String,
    procedure: CatalogProcedure,
    arguments: Vec<(usize, Expr)>,
    span: Span,
}

impl CatalogCall {
    pub(super) fn bind(
        source: &str,
        catalog: String,
        procedure: CatalogProcedure,
        call: TrinoCall,
    ) -> Result<Self, QueryServiceError> {
        let (names, required) = match procedure {
            CatalogProcedure::Register => (ARGUMENTS.as_slice(), 3),
            CatalogProcedure::Unregister => (&ARGUMENTS[..2], 2),
        };
        let span = call.span;
        let arguments = bind_call_arguments(call, names, required, |span, message| {
            QueryServiceError::from_user_error(
                AnalyzeError::invalid_argument(message, span).to_user_error(Some(source)),
            )
        })?;
        Ok(Self {
            catalog,
            procedure,
            arguments,
            span,
        })
    }

    pub(crate) fn evaluate(
        self,
        source: &str,
        constants: &mut impl DdlPropertyConstantPort,
    ) -> Result<CatalogSqlCommand, QueryServiceError> {
        let mut values = [const { None }; ARGUMENTS.len()];
        for (index, expression) in self.arguments {
            let value = evaluate_varchar(&expression, constants, |message| {
                QueryServiceError::from_user_error(
                    AnalyzeError::type_mismatch(message, expression.span())
                        .to_user_error(Some(source)),
                )
            })?;
            values[index] = super::maintenance_call::utf8(&value)?.map(str::to_owned);
        }
        let required = |name: &str, value: Option<String>| {
            value.filter(|text| !text.is_empty()).ok_or_else(|| {
                invalid_procedure_argument(
                    source,
                    self.span,
                    format!("{name} cannot be null or empty"),
                )
            })
        };
        let [
            schema,
            table,
            location,
            metadata_file_name,
            metadata_location,
        ] = values;
        let name = ObjectName {
            parts: vec![
                self.catalog,
                required("schema_name", schema)?.to_lowercase(),
                required("table_name", table)?.to_lowercase(),
            ],
        };
        match self.procedure {
            CatalogProcedure::Register => {
                let table_location = required("table_location", location)?;
                if let Some(file) = metadata_file_name.as_deref() {
                    if file.trim().is_empty() {
                        return Err(invalid_procedure_argument(
                            source,
                            self.span,
                            "metadata_file_name cannot be empty when provided as an argument",
                        ));
                    }
                    if file.contains('/') {
                        return Err(invalid_procedure_argument(
                            source,
                            self.span,
                            "metadata_file_name must be a file name without a slash",
                        ));
                    }
                }
                Ok(CatalogSqlCommand::RegisterTable {
                    name,
                    table_location,
                    metadata_file_name,
                    metadata_location,
                })
            }
            CatalogProcedure::Unregister => Ok(CatalogSqlCommand::UnregisterTable { name }),
        }
    }
}

#[cfg(test)]
mod tests;
