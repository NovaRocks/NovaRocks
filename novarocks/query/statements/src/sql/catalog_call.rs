// SPDX-License-Identifier: Apache-2.0

//! Catalog procedures bind names at admission and keep expressions in SQL order
//! until the original statement can evaluate its constants.

use super::maintenance_call::{bind_call_arguments, evaluate_varchar};
use super::property_evaluation::DdlPropertyConstantPort;
use super::table_procedure::invalid_procedure_argument;
use crate::session_error::QueryServiceError;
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

pub(super) fn system_procedure<'a>(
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
