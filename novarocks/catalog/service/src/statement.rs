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

//! DDL/DML statement handlers for the standalone engine.
//!
//! Top-level dispatchers route statement families that remain in the core
//! command kernel to connector-owned catalogs based on the parsed name and
//! current catalog/database session context.

use std::sync::Arc;

use crate::query_catalog::drop_local_table_registration_if_exists;
use bytes::Bytes;
use novarocks_catalog_types::naming::resolve_local_table_name;
use novarocks_catalog_types::schema::SqlType;
use novarocks_connector_api::connector::ConnectorControlRegistry;
use novarocks_connector_api::connector::{
    ConnectorCatalogMutationOperation, ConnectorDropTableDataDisposition, ConnectorViewRequest,
};
use novarocks_connector_types::{
    CatalogName, ConnectorErrorKind, ConnectorNamespaceIdentity, ConnectorTableIdentity,
};
use novarocks_connector_types::{
    ConnectorColumnDefinition, ConnectorColumnPath, ConnectorColumnPosition, ConnectorDataType,
    ConnectorDefaultValue, ConnectorObjectKind, ConnectorViewIdentity, CreatePolicy, DropPolicy,
};
use novarocks_query::{
    api::CommandError, protocol_delivery::QuerySessionOutput as StatementResult,
};
use novarocks_sql::semantic::command::{
    ColumnPositionSql, CommandLiteral, IcebergColumnSqlAction, IcebergSchemaSqlChange,
};
use novarocks_sql::semantic::{DefaultLiteral, ObjectName, TableColumnDef};
use novarocks_user_error::UserError;

/// Exact dependencies needed by catalog-drop statements.
///
/// This deliberately does not expose the standalone application aggregate:
/// catalog DDL needs only catalog admission, exact-generation connector
/// control, local catalog invalidation, MV guards, and view metadata lookup.
pub trait CatalogDropContext:
    crate::resolver::CatalogAdmission + crate::query_catalog::CatalogServiceSource
{
    fn table_protection(&self) -> &dyn crate::protection::TableProtection;
    fn connector_control(&self) -> &dyn ConnectorControlRegistry;
}

// ---------------------------------------------------------------------------
// DDL handlers
// ---------------------------------------------------------------------------

/// The narrow catalog mutation surface shared by the legacy engine and the
/// explicit catalog command kernel.  Keep statement helpers on this port so
/// command routing cannot recover an application facade just to resolve a
/// catalog target or issue a connector-owned mutation.
pub trait CatalogMutationContext: crate::resolver::CatalogAdmission {
    fn connector_control(&self) -> &dyn ConnectorControlRegistry;
}

pub(crate) fn execute_create_database_statement(
    context: &impl CatalogMutationContext,
    name: &ObjectName,
    if_not_exists: bool,
    properties: &[(String, novarocks_connector_types::DdlPropertyValue)],
    current_catalog: Option<&str>,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<StatementResult, CommandError> {
    let target = crate::resolver::resolve_namespace_target(context, name, current_catalog)?;
    let catalog_name = mutation_catalog_name(&target.catalog)?;
    crate::connector::mutation::execute_catalog_mutation(
        context.connector_control(),
        &catalog_name,
        ConnectorCatalogMutationOperation::CreateNamespace {
            properties: properties
                .iter()
                .map(|(name, value)| (Arc::from(name.as_str()), value.clone()))
                .collect(),
            namespace: ConnectorNamespaceIdentity {
                catalog_name: catalog_name.clone(),
                namespace: Arc::from(target.namespace),
            },
            policy: if if_not_exists {
                CreatePolicy::NoOpIfExists
            } else {
                CreatePolicy::FailIfExists
            },
        },
        connector_context.clone(),
    )?;
    Ok(StatementResult::Ok)
}

/// Lower complete column defaults through the original typed literal author.
pub fn lower_semantic_create_table_columns(
    columns: &[novarocks_sql::semantic::command::TableColumnSqlCommand],
) -> Result<Vec<TableColumnDef>, CommandError> {
    columns
        .iter()
        .map(|column| {
            Ok(TableColumnDef {
                comment: match &column.comment {
                    Some(CommandLiteral::String(value)) => Some(value.clone()),
                    Some(_) => return Err("Expected a string column comment".to_string().into()),
                    None => None,
                },
                name: column.name.clone(),
                nullable: column.nullable.unwrap_or(true),
                default: lower_semantic_default_literal(
                    &column.name,
                    column.default.as_ref(),
                    &column.data_type,
                )?,
                data_type: column.data_type.clone(),
            })
        })
        .collect()
}

/// The value cannot be stored in the column.
pub(crate) fn invalid_default_value(message: impl Into<String>) -> UserError {
    novarocks_query::sql::dml_admission::DmlAdmissionError::InvalidDefaultColumnValue
        .without_location(message)
}

/// The value converts to the column type but is not written as the column needs it.
pub(crate) fn invalid_default_argument(message: impl Into<String>) -> UserError {
    novarocks_sql::analyze_error::AnalyzeError::invalid_argument(
        message,
        novarocks_sql_parser::SYNTHETIC,
    )
    .to_user_error(None)
}

fn lower_semantic_default_literal(
    column: &str,
    literal: Option<&CommandLiteral>,
    data_type: &SqlType,
) -> Result<Option<DefaultLiteral>, CommandError> {
    let Some(literal) = literal.filter(|_| !contains_json_leaf(data_type)) else {
        // Preserve the declaration for the Connector's actual-target admission.
        // A JSON target cannot store a default, so there is no default to lower.
        return Ok(None);
    };
    column_default(literal, data_type)
        .map(Some)
        .map_err(|refusal| {
            CommandError::from_user_error(match refusal {
                DefaultRefusal::Value => invalid_default_value(format!(
                    "DEFAULT value is not valid for the type of column '{column}'"
                )),
                DefaultRefusal::Form(expected) => invalid_default_argument(format!(
                    "DEFAULT of column '{column}' must be written as {expected}"
                )),
            })
        })
}

fn contains_json_leaf(data_type: &SqlType) -> bool {
    match data_type {
        SqlType::Json => true,
        SqlType::Array(element) => contains_json_leaf(element),
        SqlType::Map(key, value) => contains_json_leaf(key) || contains_json_leaf(value),
        SqlType::Struct(fields) => fields.iter().any(|(_, field)| contains_json_leaf(field)),
        _ => false,
    }
}

fn mutation_catalog_name(catalog: &str) -> Result<CatalogName, String> {
    CatalogName::parse(catalog).map_err(|error| error.to_string())
}

pub fn connector_column(column: &TableColumnDef) -> Result<ConnectorColumnDefinition, String> {
    Ok(ConnectorColumnDefinition {
        comment: column.comment.as_deref().map(Arc::from),
        name: Arc::from(column.name.as_str()),
        data_type: connector_data_type(&column.data_type)?,
        nullable: column.nullable,
        default: column.default.as_ref().map(connector_default).transpose()?,
    })
}

pub fn connector_data_type(data_type: &SqlType) -> Result<ConnectorDataType, String> {
    let unsupported = |name: &str| format!("{name} is unsupported as a connector column type");
    Ok(match data_type {
        SqlType::Boolean => ConnectorDataType::Boolean,
        SqlType::TinyInt => ConnectorDataType::TinyInt,
        SqlType::SmallInt => ConnectorDataType::SmallInt,
        SqlType::Int => ConnectorDataType::Int,
        SqlType::BigInt => ConnectorDataType::BigInt,
        SqlType::LargeInt => return Err(unsupported("LARGEINT")),
        SqlType::Float => ConnectorDataType::Float,
        SqlType::Double => ConnectorDataType::Double,
        SqlType::Decimal { precision, scale } => ConnectorDataType::Decimal {
            precision: *precision,
            scale: *scale,
        },
        SqlType::String => ConnectorDataType::String,
        SqlType::BoundedCharacter(character) => ConnectorDataType::BoundedCharacter(*character),
        SqlType::Json => ConnectorDataType::Json,
        SqlType::Binary => ConnectorDataType::Binary,
        SqlType::Object | SqlType::Percentile => {
            return Err(
                "internal opaque value domains are not supported connector column types".into(),
            );
        }
        SqlType::Date => ConnectorDataType::Date,
        SqlType::DateTime => ConnectorDataType::DateTime,
        SqlType::DateTimeNs => ConnectorDataType::DateTimeNs,
        SqlType::Time => ConnectorDataType::Time,
        SqlType::Temporal(declaration) => ConnectorDataType::Temporal(*declaration),
        SqlType::Array(element) => {
            ConnectorDataType::Array(Box::new(connector_data_type(element)?))
        }
        SqlType::Map(key, value) => ConnectorDataType::Map(
            Box::new(connector_data_type(key)?),
            Box::new(connector_data_type(value)?),
        ),
        SqlType::Struct(fields) => ConnectorDataType::Struct(
            fields
                .iter()
                .map(|(name, data_type)| {
                    Ok(novarocks_connector_types::ConnectorStructField {
                        name: Arc::from(name.as_str()),
                        data_type: connector_data_type(data_type)?,
                        // SQL's current struct AST has no child-nullability bit.
                        nullable: true,
                    })
                })
                .collect::<Result<_, String>>()?,
        ),
        SqlType::Variant => ConnectorDataType::Variant,
        SqlType::Number => return Err(unsupported("NUMBER")),
        SqlType::JsonPath => return Err(unsupported("JsonPath")),
        SqlType::HyperLogLog => return Err(unsupported("HyperLogLog")),
        SqlType::QDigestBigint => return Err(unsupported("qdigest(bigint)")),
        SqlType::QDigestReal => return Err(unsupported("qdigest(real)")),
        SqlType::QDigestDouble => return Err(unsupported("qdigest(double)")),
        SqlType::TDigest => return Err(unsupported("tdigest")),
        SqlType::SetDigest => return Err(unsupported("setdigest")),
        SqlType::Color => return Err(unsupported("color")),
        SqlType::IpAddress => return Err(unsupported("ipaddress")),
        SqlType::Uuid => ConnectorDataType::Uuid,
    })
}

fn connector_default(value: &DefaultLiteral) -> Result<ConnectorDefaultValue, String> {
    Ok(match value {
        DefaultLiteral::Null => ConnectorDefaultValue::Null,
        DefaultLiteral::Bool(value) => ConnectorDefaultValue::Bool(*value),
        DefaultLiteral::Int(value) => ConnectorDefaultValue::Int(*value),
        DefaultLiteral::Float(value) => ConnectorDefaultValue::Float(*value),
        DefaultLiteral::Decimal { unscaled, scale } => ConnectorDefaultValue::Decimal {
            unscaled: *unscaled,
            scale: *scale,
        },
        DefaultLiteral::String(value) => ConnectorDefaultValue::String(Arc::from(value.as_str())),
        DefaultLiteral::Date(value) => ConnectorDefaultValue::Date(*value),
        DefaultLiteral::DateTime(value) => ConnectorDefaultValue::DateTime(*value),
        DefaultLiteral::Temporal { data_type, value } => ConnectorDefaultValue::Temporal {
            data_type: *data_type,
            value: *value,
        },
        DefaultLiteral::Uuid(bytes) => ConnectorDefaultValue::Uuid(*bytes),
        DefaultLiteral::Binary(value) => {
            ConnectorDefaultValue::Binary(Bytes::copy_from_slice(value))
        }
    })
}

// Ownership: `ColumnPath` and `AddPosition` are this module's own parsed
// schema-change AST types, so lowering them onto the connector SPI is catalog
// statement work, not query assembly. Partition transform facts use the
// shared Query Application projection author.
pub(crate) fn connector_schema_path(path: ColumnPath) -> ConnectorColumnPath {
    ConnectorColumnPath {
        segments: path
            .segments()
            .iter()
            .map(|segment| Arc::from(segment.as_str()))
            .collect(),
    }
}

pub(crate) fn connector_schema_position(position: AddPosition) -> ConnectorColumnPosition {
    match position {
        AddPosition::Default => ConnectorColumnPosition::Default,
        AddPosition::First => ConnectorColumnPosition::First,
        AddPosition::After(column) => ConnectorColumnPosition::After {
            column: Arc::from(column),
        },
        AddPosition::Before(column) => ConnectorColumnPosition::Before {
            column: Arc::from(column),
        },
    }
}

pub fn execute_drop_database_statement(
    context: &impl CatalogDropContext,
    name: &ObjectName,
    current_catalog: Option<&str>,
    if_exists: bool,
    force: bool,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<StatementResult, CommandError> {
    let target = crate::resolver::resolve_namespace_target(context, name, current_catalog)?;
    let catalog_name = mutation_catalog_name(&target.catalog)?;
    if force {
        let lease = context
            .connector_control()
            .acquire_current(&catalog_name)
            .map_err(|error| error.to_string())?;
        let Some((tables, views)) = enumerate_admitted_force_drop_children(
            &lease,
            ConnectorNamespaceIdentity {
                catalog_name: catalog_name.clone(),
                namespace: Arc::from(target.namespace.as_str()),
            },
            if_exists,
            connector_context,
        )?
        else {
            return Ok(StatementResult::Ok);
        };
        for table in tables {
            crate::connector::mutation::execute_catalog_mutation(
                context.connector_control(),
                &catalog_name,
                ConnectorCatalogMutationOperation::DropTable {
                    table: ConnectorTableIdentity {
                        catalog_name: catalog_name.clone(),
                        namespace: Arc::from(target.namespace.as_str()),
                        table: Arc::from(table.as_str()),
                    },
                    // FORCE expands a namespace delete from a non-transactional
                    // listing. A child may disappear before its mutation starts,
                    // so every child delete is idempotent; the final namespace
                    // mutation retains the statement-level IF EXISTS contract.
                    policy: DropPolicy::NoOpIfMissing,
                    data_disposition: ConnectorDropTableDataDisposition::Purge,
                    managed: None,
                },
                connector_context.clone(),
            )?;

            drop_local_table_registration_if_exists(context, &target.namespace, &table)?;
        }
        for view in views {
            crate::connector::mutation::execute_catalog_mutation(
                context.connector_control(),
                &catalog_name,
                ConnectorCatalogMutationOperation::DropView {
                    view: ConnectorViewIdentity {
                        catalog_name: catalog_name.clone(),
                        namespace: Arc::from(target.namespace.as_str()),
                        view: Arc::from(view.as_str()),
                    },
                    policy: DropPolicy::FailIfMissing,
                },
                connector_context.clone(),
            )?;
        }
    }
    crate::connector::mutation::execute_catalog_mutation(
        context.connector_control(),
        &catalog_name,
        ConnectorCatalogMutationOperation::DropNamespace {
            cascade: false,
            namespace: ConnectorNamespaceIdentity {
                catalog_name: catalog_name.clone(),
                namespace: Arc::from(target.namespace),
            },
            policy: if if_exists {
                DropPolicy::NoOpIfMissing
            } else {
                DropPolicy::FailIfMissing
            },
        },
        connector_context.clone(),
    )?;
    Ok(StatementResult::Ok)
}

type AdmittedForceDropChildren = (Vec<String>, Vec<String>);

fn enumerate_admitted_force_drop_children(
    lease: &novarocks_connector_api::connector::ConnectorControlPlanningPin,
    namespace_identity: ConnectorNamespaceIdentity,
    if_exists: bool,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<Option<AdmittedForceDropChildren>, String> {
    // FORCE is one namespace mutation. Ask the exact owner before its
    // decomposition can encounter a weaker read or child-operation error.
    lease
        .derive_mutation_lease()
        .and_then(|mutation| {
            mutation.admit_operation(
                novarocks_connector_types::ConnectorMutationOperationId::from_bytes(
                    uuid::Uuid::now_v7().into_bytes(),
                ),
                ConnectorCatalogMutationOperation::DropNamespace {
                    cascade: false,
                    namespace: namespace_identity.clone(),
                    policy: if if_exists {
                        DropPolicy::NoOpIfMissing
                    } else {
                        DropPolicy::FailIfMissing
                    },
                },
                connector_context.clone(),
            )
        })
        .map_err(|error| error.to_string())?;
    let namespace_exists = lease
        .binding()
        .metadata()
        .namespace_exists(
            novarocks_connector_api::connector::ConnectorNamespaceRequest {
                namespace: namespace_identity.clone(),
                context: connector_context.clone(),
            },
        )
        .map_err(|error| error.to_string())?;
    if !namespace_exists {
        if if_exists {
            return Ok(None);
        }
        return Err(format!(
            "namespace `{}` does not exist",
            namespace_identity.namespace
        ));
    }
    let mut tables = lease
        .binding()
        .metadata()
        .list_tables(
            novarocks_connector_api::connector::ConnectorListTablesRequest {
                namespace: namespace_identity.clone(),
                page_size: novarocks_connector_api::connector::ConnectorListingPageSize::DEFAULT,
                context: connector_context.clone(),
            },
        )
        .map_err(|error| error.to_string())?
        .into_iter()
        .map(|identity| identity.table.to_string())
        .collect::<Vec<_>>();
    tables.sort();
    // Complete every child enumeration before the first destructive mutation.
    // Unsupported view metadata cannot establish authoritative absence.
    let view_metadata = lease
        .binding()
        .view_metadata()
        .ok_or_else(|| "view enumeration is not supported by this catalog".to_string())?;
    let classified_views = view_metadata
        .list_classified_views(
            novarocks_connector_api::connector::ConnectorListViewsRequest {
                namespace: namespace_identity.clone(),
                page_size: novarocks_connector_api::connector::ConnectorListingPageSize::DEFAULT,
                context: connector_context.clone(),
            },
        )
        .map_err(|error| error.to_string())?;
    let mut views = Vec::new();
    let mut materialized_views = Vec::new();
    for (identity, kind) in classified_views {
        match kind {
            ConnectorObjectKind::View => views.push(identity.view.to_string()),
            ConnectorObjectKind::MaterializedView { .. } => {
                materialized_views.push(identity.view.to_string());
            }
            ConnectorObjectKind::Table => return Err("Unexpected table in view listing".into()),
        }
    }
    if !materialized_views.is_empty() {
        materialized_views.sort();
        return Err(format!(
            "Cannot drop schema {}.{} with CASCADE: materialized views exist: {}",
            namespace_identity.catalog_name.as_str(),
            namespace_identity.namespace,
            materialized_views.join(", "),
        ));
    }
    views.sort();
    Ok(Some((tables, views)))
}

pub(crate) fn execute_drop_table_statement(
    context: &impl CatalogDropContext,
    name: &ObjectName,
    current_catalog: Option<&str>,
    current_database: &str,
    if_exists: bool,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<StatementResult, CommandError> {
    let target = match crate::resolver::resolve_existing_table_target(
        context,
        name,
        current_catalog,
        current_database,
    ) {
        Ok(target) => target,
        Err(crate::resolver::TargetResolutionError::Message(_))
            if current_catalog.is_none() && name.parts.len() <= 2 =>
        {
            // External parquet tables registered through the embedding API are
            // still catalog-only entries. Dropping them does not involve a
            // connector backend.
            return drop_local_catalog_table(context, name, current_database, if_exists);
        }
        Err(err) => return Err((err).into()),
    };
    let exact_lease = crate::connector::acquire_metadata_planning_pin(
        context.connector_control(),
        &target.catalog,
    )?;
    let missing_table = |error: CommandError| {
        if target.connector_name.as_str() == "iceberg" {
            let kind = external_view_kind(&exact_lease, &target, connector_context)?;
            if let Some(hint) = drop_table_view_hint(&target, kind) {
                return Err(hint.into());
            }
            if if_exists {
                cleanup_iceberg_drop_table_registration_if_exists(context, &target)?;
                return Ok(StatementResult::Ok);
            }
        } else if if_exists {
            return Ok(StatementResult::Ok);
        }
        Err(error)
    };
    let connector_context = novarocks_query::preparation::request::context_for_planning_pin_typed(
        &exact_lease,
        connector_context.clone(),
    )
    .map_err(crate::connector::mutation::command_error_from_connector)?;
    let catalog_name = exact_lease.binding().descriptor().catalog_name.clone();
    use novarocks_connector_api::connector::{
        ConnectorDropPreparation, ConnectorTableRequest, ConnectorTableResolution,
    };
    let operation = novarocks_connector_types::ConnectorMutationOperationId::from_bytes(
        uuid::Uuid::now_v7().into_bytes(),
    );
    let table = ConnectorTableIdentity {
        catalog_name: catalog_name.clone(),
        namespace: Arc::from(target.namespace.as_str()),
        table: Arc::from(target.table.as_str()),
    };
    let prepared = exact_lease
        .binding()
        .metadata()
        .prepare_table_drop(
            ConnectorTableRequest {
                table: table.clone(),
                resolution: ConnectorTableResolution::StrictBaseTable,
                context: connector_context.clone(),
            },
            operation,
            exact_lease.binding().execution_catalog_handle().cloned(),
        )
        .map_err(crate::connector::mutation::command_error_from_connector)?;
    match prepared {
        Some(ConnectorDropPreparation::Missing) => {
            return missing_table(
                format!(
                    "Iceberg table {}.{} does not exist",
                    target.namespace, target.table
                )
                .into(),
            );
        }
        Some(ConnectorDropPreparation::Ready(view)) => context
            .table_protection()
            .check_prepared_drop(&target, &view)
            .map_err(|e| e.to_string())?,
        Some(ConnectorDropPreparation::Damaged) => {}
        None => {
            match context.table_protection().check_drop(
                &exact_lease,
                &target,
                connector_context.clone(),
            ) {
                Ok(()) => {}
                Err(error) if error.target_missing() => {
                    return missing_table(error.to_string().into());
                }
                Err(crate::protection::StorageGuardError::TableBinding(error))
                    if error.kind() == ConnectorErrorKind::CorruptData =>
                {
                    return Err(crate::connector::mutation::command_error_from_connector(
                        novarocks_connector_types::ConnectorError::new(
                            ConnectorErrorKind::Unsupported,
                            "Dropping a corrupted table is not supported by this catalog",
                        ),
                    ));
                }
                Err(error) => return Err(error.to_string().into()),
            }
            match crate::connector::metadata_load_connector_table_with_planning_pin_typed(
                &exact_lease,
                connector_context.clone(),
                &target.namespace,
                &target.table,
                novarocks_connector_api::connector::ConnectorTableResolution::StrictBaseTable,
            ) {
                Ok(_) => {}
                Err(error)
                    if target.connector_name.as_str() == "iceberg"
                        && error.kind() == ConnectorErrorKind::NotFound =>
                {
                    return missing_table(error.to_string().into());
                }
                Err(error) => return Err(error.to_string().into()),
            };
        }
    }
    let lease = exact_lease
        .derive_mutation_lease()
        .map_err(crate::connector::mutation::command_error_from_connector)?;
    match crate::connector::mutation::resolve_catalog_mutation_with_lease(
        &lease,
        operation,
        ConnectorCatalogMutationOperation::DropTable {
            table,
            policy: if if_exists {
                DropPolicy::NoOpIfMissing
            } else {
                DropPolicy::FailIfMissing
            },
            data_disposition: ConnectorDropTableDataDisposition::Purge,
            managed: None,
        },
        connector_context.clone(),
    ) {
        crate::connector::mutation::ResolvedCatalogMutation::KnownCommitted(completed) => {
            if let novarocks_connector_api::connector::ExternalMutationFinalization::Failed(
                failure,
            ) = completed.finalization
            {
                return Err((novarocks_query::engine_error::EngineError::commit_known_committed_finalize_failed(failure.to_string()).to_string()).into());
            }
            if target.connector_name.as_str() == "iceberg" {
                drop_local_table_registration_if_exists(context, &target.namespace, &target.table)?;
            }
            Ok(StatementResult::Ok)
        }
        crate::connector::mutation::ResolvedCatalogMutation::KnownUncommitted {
            failure,
            cleanup,
        } => drop_table_failure_with_view_check(failure, &cleanup, missing_table),
        crate::connector::mutation::ResolvedCatalogMutation::CommitUnknown { failure, .. } => Err(
            (novarocks_query::engine_error::EngineError::commit_unknown(failure.to_string())
                .to_bracketed_user_message())
            .into(),
        ),
        crate::connector::mutation::ResolvedCatalogMutation::ContractFailure { error, .. } => {
            Err((error.to_string()).into())
        }
    }
}

fn drop_table_failure_with_view_check(
    failure: novarocks_connector_api::connector::ConnectorMutationFailure,
    cleanup: &novarocks_connector_api::connector::ExternalMutationFinalization,
    missing_table: impl FnOnce(CommandError) -> Result<StatementResult, CommandError>,
) -> Result<StatementResult, CommandError> {
    let error: CommandError = novarocks_query::engine_error::EngineError::commit_known_uncommitted(
        crate::connector::mutation::known_uncommitted_message(&failure, cleanup),
    )
    .to_string()
    .into();
    if failure.kind() == novarocks_connector_api::connector::ConnectorMutationFailureKind::NotFound
        && matches!(
            cleanup,
            novarocks_connector_api::connector::ExternalMutationFinalization::Complete
        )
    {
        return missing_table(error);
    }
    Err(error)
}

fn cleanup_iceberg_drop_table_registration_if_exists(
    context: &impl CatalogDropContext,
    target: &crate::resolver::ResolvedTableTarget,
) -> Result<(), String> {
    drop_local_table_registration_if_exists(context, &target.namespace, &target.table)
}

fn drop_local_catalog_table(
    context: &impl CatalogDropContext,
    name: &ObjectName,
    current_database: &str,
    if_exists: bool,
) -> Result<StatementResult, CommandError> {
    let resolved = resolve_local_table_name(name.parts.as_slice(), current_database)?;
    let mut guard = context
        .catalog_service()
        .local()
        .write()
        .expect("standalone catalog write lock");
    match guard.drop_table(&resolved.database, &resolved.table) {
        Ok(()) => Ok(StatementResult::Ok),
        Err(err) if if_exists && err.contains("unknown") => Ok(StatementResult::Ok),
        Err(err) => Err((err).into()),
    }
}

fn external_view_kind(
    lease: &novarocks_connector_api::connector::ConnectorControlPlanningPin,
    target: &crate::resolver::ResolvedTableTarget,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<Option<ConnectorObjectKind>, String> {
    let binding = lease.binding();
    let Some(view_metadata) = binding.view_metadata() else {
        return Ok(None);
    };
    let catalog_name = binding.descriptor().catalog_name.clone();
    match view_metadata.classify_view(ConnectorViewRequest {
        view: ConnectorViewIdentity {
            catalog_name,
            namespace: Arc::from(target.namespace.as_str()),
            view: Arc::from(target.table.as_str()),
        },
        context: novarocks_query::preparation::request::context_for_planning_pin(
            lease,
            connector_context.clone(),
        )?,
    }) {
        Err(error)
            if matches!(
                error.kind(),
                ConnectorErrorKind::NotFound | ConnectorErrorKind::Unsupported
            ) =>
        {
            Ok(None)
        }
        Err(error) => Err(error.to_string()),
        Ok(kind) => Ok(kind),
    }
}

fn drop_table_view_hint(
    target: &crate::resolver::ResolvedTableTarget,
    kind: Option<ConnectorObjectKind>,
) -> Option<String> {
    let kind = kind?;
    let name = format!("{}.{}.{}", target.catalog, target.namespace, target.table);
    match kind {
        ConnectorObjectKind::View => Some(format!("{name} is a view, use DROP VIEW")),
        ConnectorObjectKind::MaterializedView { .. } => Some(format!(
            "Table '{name}' does not exist, but a materialized view with that name exists. Did you mean DROP MATERIALIZED VIEW {name}?"
        )),
        ConnectorObjectKind::Table => None,
    }
}

// ---------------------------------------------------------------------------
// DML handlers
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// ADD FILES SQL parsing
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct AlterIcebergSchemaStmt {
    pub(crate) if_table_exists: bool,
    pub(crate) column_condition: novarocks_connector_types::ColumnCondition,
    pub(crate) table: ObjectName,
    pub(crate) change: IcebergSchemaChange,
}

/// Lowers a semantic schema change to the catalog product request.
pub(crate) fn lower_semantic_iceberg_schema_change(
    change: &IcebergSchemaSqlChange,
) -> Result<IcebergSchemaChange, CommandError> {
    match change {
        IcebergSchemaSqlChange::AddColumn {
            path,
            data_type,
            nullable,
            default,
            position,
        } => {
            if matches!(nullable, Some(false)) {
                return Err(
                    "ADD COLUMN NOT NULL is not supported for Iceberg schema evolution"
                        .to_string()
                        .into(),
                );
            }
            let (parent, name) = semantic_add_column_path(path)?;
            // Trino adds a field to a ROW column without its DEFAULT.
            let default = default.as_ref().filter(|_| parent.is_empty());
            let default = lower_semantic_default_literal(&name, default, data_type)?;
            Ok(IcebergSchemaChange::AddColumn {
                parent,
                name,
                data_type: data_type.clone(),
                default,
                position: lower_semantic_add_position(position, true)?,
            })
        }
        IcebergSchemaSqlChange::DropColumn { path } => Ok(IcebergSchemaChange::DropColumn {
            path: semantic_column_path(path)?,
        }),
        IcebergSchemaSqlChange::RenameColumn { from, to } => {
            let path = semantic_column_path(from)?;
            let target = semantic_column_path(to)?;
            let source_parent = path.parent();
            let target_parent = target.parent();
            if !target_parent.is_empty() && target_parent != source_parent {
                return Err(
                    "RENAME COLUMN target must share the same parent path as the source"
                        .to_string()
                        .into(),
                );
            }
            Ok(IcebergSchemaChange::RenameColumn {
                path,
                new_name: target
                    .last()
                    .expect("semantic column path is non-empty")
                    .to_owned(),
            })
        }
        IcebergSchemaSqlChange::ModifyColumn { path, data_type } => {
            Ok(IcebergSchemaChange::ModifyColumn {
                path: semantic_column_path(path)?,
                new_type: data_type.clone(),
            })
        }
        IcebergSchemaSqlChange::AlterColumn { path, action } => {
            let path = semantic_column_path(path)?;
            match action {
                IcebergColumnSqlAction::Reorder(position) => Ok(IcebergSchemaChange::Reorder {
                    path,
                    position: lower_semantic_add_position(position, false)?,
                }),
                IcebergColumnSqlAction::SetNullable(nullable) => {
                    Ok(IcebergSchemaChange::SetNullable {
                        path,
                        nullable: *nullable,
                    })
                }
                IcebergColumnSqlAction::Comment(comment) => {
                    Ok(IcebergSchemaChange::UpdateComment {
                        path,
                        comment: semantic_property_string(comment).map_err(|_| {
                            "ALTER COLUMN COMMENT requires a string literal".to_string()
                        })?,
                    })
                }
            }
        }
    }
}

fn semantic_property_string(literal: &CommandLiteral) -> Result<String, String> {
    match literal {
        CommandLiteral::String(value) => Ok(value.clone()),
        _ => Err("TBLPROPERTIES key/value must be a string literal".to_string()),
    }
}

fn semantic_column_path(parts: &[String]) -> Result<ColumnPath, String> {
    if parts.is_empty() {
        return Err("column path is empty".to_string());
    }
    Ok(ColumnPath::from_segments(parts.to_vec()))
}

fn semantic_add_column_path(parts: &[String]) -> Result<(ColumnPath, String), String> {
    let mut path = semantic_column_path(parts)?;
    let name = path
        .segments
        .pop()
        .ok_or_else(|| "ADD COLUMN requires a column path".to_string())?;
    Ok((path, name))
}

fn lower_semantic_add_position(
    position: &ColumnPositionSql,
    add_column: bool,
) -> Result<AddPosition, String> {
    let target = |path: &[String]| {
        let path = semantic_column_path(path)?;
        if add_column && path.segments.len() != 1 {
            return Err(
                "ADD COLUMN position target must be a single column identifier".to_string(),
            );
        }
        path.last()
            .map(str::to_owned)
            .ok_or_else(|| "column position target is empty".to_string())
    };
    match position {
        ColumnPositionSql::Default => Ok(AddPosition::Default),
        ColumnPositionSql::First => Ok(AddPosition::First),
        ColumnPositionSql::After(path) => Ok(AddPosition::After(target(path)?)),
        ColumnPositionSql::Before(path) => Ok(AddPosition::Before(target(path)?)),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ColumnPath {
    segments: Vec<String>,
}

impl ColumnPath {
    pub(crate) fn root() -> Self {
        Self {
            segments: Vec::new(),
        }
    }

    pub(crate) fn parse(input: &str) -> Result<Self, String> {
        if input.is_empty() {
            return Err("column path is empty".to_string());
        }
        let mut segments = Vec::new();
        for raw in input.split('.') {
            if raw.is_empty() {
                return Err(format!("invalid column path '{input}': empty segment"));
            }
            segments.push(raw.to_ascii_lowercase());
        }
        Ok(Self { segments })
    }

    pub(crate) fn from_segments(segments: Vec<String>) -> Self {
        Self {
            segments: segments
                .into_iter()
                .map(|s| s.to_ascii_lowercase())
                .collect(),
        }
    }

    pub(crate) fn segments(&self) -> &[String] {
        &self.segments
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.segments.is_empty()
    }

    pub(crate) fn last(&self) -> Option<&str> {
        self.segments.last().map(String::as_str)
    }

    pub(crate) fn parent(&self) -> ColumnPath {
        if self.segments.is_empty() {
            return ColumnPath::root();
        }
        Self {
            segments: self.segments[..self.segments.len() - 1].to_vec(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AddPosition {
    Default,
    First,
    After(String),
    Before(String),
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum IcebergSchemaChange {
    AddColumn {
        parent: ColumnPath,
        name: String,
        data_type: SqlType,
        default: Option<DefaultLiteral>,
        position: AddPosition,
    },
    DropColumn {
        path: ColumnPath,
    },
    RenameColumn {
        path: ColumnPath,
        new_name: String,
    },
    ModifyColumn {
        path: ColumnPath,
        new_type: SqlType,
    },
    SetNullable {
        path: ColumnPath,
        nullable: bool,
    },
    Reorder {
        path: ColumnPath,
        position: AddPosition,
    },
    UpdateComment {
        path: ColumnPath,
        comment: String,
    },
}

/// Trino checks a column default twice and names the two refusals differently.
enum DefaultRefusal {
    /// The value does not convert to the column type.
    Value,
    /// The value converts, but the column accepts only the form named here.
    Form(&'static str),
}

/// The default a literal gives a column of `data_type`. Text is accepted only
/// for character, floating-point and decimal columns.
fn column_default(
    literal: &CommandLiteral,
    data_type: &SqlType,
) -> Result<DefaultLiteral, DefaultRefusal> {
    use DefaultRefusal::{Form, Value};
    use novarocks_functions::temporal_value::{parse_time_literal, parse_timestamp_literal};
    use novarocks_scalar_types::{CharacterKind, TemporalType};

    if matches!(literal, CommandLiteral::Null) {
        return Ok(DefaultLiteral::Null);
    }
    match data_type {
        SqlType::Boolean => match literal {
            CommandLiteral::Bool(value) => Ok(DefaultLiteral::Bool(*value)),
            CommandLiteral::Typed { type_name, value }
                if type_name.eq_ignore_ascii_case("boolean")
                    && ["true", "false"]
                        .iter()
                        .any(|text| value.eq_ignore_ascii_case(text)) =>
            {
                Err(Form("TRUE or FALSE"))
            }
            _ => Err(Value),
        },
        SqlType::TinyInt | SqlType::SmallInt | SqlType::Int | SqlType::BigInt => {
            let form = Err(Form("an integer without a type name"));
            let limit = match data_type {
                SqlType::TinyInt => 1i128 << 7,
                SqlType::SmallInt => 1 << 15,
                SqlType::Int => 1 << 31,
                _ => 1 << 63,
            };
            match literal {
                CommandLiteral::Number(text) => match text.parse::<i64>() {
                    Ok(value) if (-limit..limit).contains(&i128::from(value)) => {
                        Ok(DefaultLiteral::Int(value))
                    }
                    _ => Err(Value),
                },
                CommandLiteral::Bool(_) => form,
                CommandLiteral::String(text) if text.trim().parse::<i64>().is_err() => Err(Value),
                _ => match default_number(literal) {
                    Some(value) if (-limit as f64..limit as f64).contains(&value.round()) => form,
                    _ => Err(Value),
                },
            }
        }
        SqlType::Float | SqlType::Double => match literal {
            CommandLiteral::Bool(_) => Err(Form("a number")),
            _ => default_number(literal)
                .map(DefaultLiteral::Float)
                .ok_or(Value),
        },
        SqlType::Decimal { precision, scale } => decimal_default(literal, *precision, *scale),
        SqlType::Date => match literal {
            CommandLiteral::Typed { type_name, value }
                if type_name.eq_ignore_ascii_case("date") =>
            {
                default_date(value).map(DefaultLiteral::Date).ok_or(Value)
            }
            CommandLiteral::String(text) if default_date(text).is_some() => Err(Form("DATE '...'")),
            _ if matches!(valid_temporal_default(literal), Some("timestamp")) => {
                Err(Form("DATE '...'"))
            }
            _ => Err(Value),
        },
        SqlType::Temporal(target) => {
            let (name, form) = match target {
                TemporalType::Time(_) => ("time", "TIME '...'"),
                TemporalType::TimeWithTimeZone(_) => ("time", "TIME '...' with an offset"),
                TemporalType::Timestamp(_) => ("timestamp", "TIMESTAMP '...' without a time zone"),
                TemporalType::TimestampWithTimeZone(_) => {
                    ("timestamp", "TIMESTAMP '...' with a time zone")
                }
                TemporalType::Interval(_) => return Err(Value),
            };
            let parse = |text: &str| {
                if name == "time" {
                    parse_time_literal(text)
                } else {
                    parse_timestamp_literal(text)
                }
            };
            match literal {
                CommandLiteral::Typed { type_name, value }
                    if type_name.eq_ignore_ascii_case(name) =>
                {
                    let parsed = parse(value).map_err(|_| Value)?;
                    if std::mem::discriminant(&parsed.ty) == std::mem::discriminant(target) {
                        Ok(DefaultLiteral::Temporal {
                            data_type: parsed.ty,
                            value: parsed.value,
                        })
                    } else {
                        Err(Form(form))
                    }
                }
                CommandLiteral::String(text) if name == "time" && parse(text).is_ok() => {
                    Err(Form(form))
                }
                _ => match valid_temporal_default(literal) {
                    // A DATE has no time of day to give a TIME column.
                    Some("date") if name == "time" => Err(Value),
                    Some(_) => Err(Form(form)),
                    None => Err(Value),
                },
            }
        }
        SqlType::Uuid => match literal {
            CommandLiteral::Uuid(bytes) => Ok(DefaultLiteral::Uuid(*bytes)),
            CommandLiteral::String(text) if novarocks_functions::parse_uuid(text).is_some() => {
                Err(Form("UUID '...'"))
            }
            CommandLiteral::Binary(bytes) if bytes.len() == 16 => Err(Form("UUID '...'")),
            _ => Err(Value),
        },
        SqlType::Binary => match literal {
            CommandLiteral::Binary(value) => Ok(DefaultLiteral::Binary(value.clone())),
            CommandLiteral::String(_) | CommandLiteral::Uuid(_) => Err(Form("X'...'")),
            _ => Err(Value),
        },
        SqlType::String | SqlType::BoundedCharacter(_) => {
            let form = Err(Form("a string without a type name"));
            let bounded_varchar = matches!(
                data_type,
                SqlType::BoundedCharacter(character)
                    if character.kind() == CharacterKind::Varchar
            );
            match literal {
                CommandLiteral::String(value) => Ok(DefaultLiteral::String(value.clone())),
                CommandLiteral::Typed { type_name, .. }
                    if ["varchar", "char"]
                        .iter()
                        .any(|name| type_name.eq_ignore_ascii_case(name)) =>
                {
                    form
                }
                _ if bounded_varchar => Err(Value),
                // Every valid value has a text form.
                CommandLiteral::Typed { type_name, .. }
                    if !type_name.eq_ignore_ascii_case("json")
                        && !type_name.eq_ignore_ascii_case("boolean")
                        && default_number(literal).is_none()
                        && valid_temporal_default(literal).is_none() =>
                {
                    Err(Value)
                }
                _ => form,
            }
        }
        _ => Err(Value),
    }
}

/// The number a literal denotes, in any numeric form or as text.
fn default_number(literal: &CommandLiteral) -> Option<f64> {
    let (type_name, text) = match literal {
        CommandLiteral::Number(text) => ("bigint", text),
        CommandLiteral::String(text) => ("double", text),
        CommandLiteral::Typed { type_name, value } => (type_name.as_str(), value),
        _ => return None,
    };
    match type_name.to_ascii_lowercase().as_str() {
        "tinyint" | "smallint" | "integer" | "int" | "bigint" => {
            text.trim().parse::<i64>().ok().map(|value| value as f64)
        }
        "decimal" => {
            exact_decimal(text)?;
            text.parse().ok()
        }
        "real" | "double" => {
            let text = text.trim();
            let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
            // Rust also reads `inf` and `nan`, which are not SQL numbers.
            if !matches!(unsigned, "NaN" | "Infinity")
                && !unsigned.starts_with(|first: char| first.is_ascii_digit() || first == '.')
            {
                return None;
            }
            text.parse().ok()
        }
        _ => None,
    }
}

/// The unscaled digits and scale of plain decimal text.
fn exact_decimal(text: &str) -> Option<(i128, u32)> {
    let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    let digits = format!("{whole}{fraction}");
    if !digits.bytes().all(|digit| digit.is_ascii_digit()) {
        return None;
    }
    let magnitude = digits.parse::<i128>().ok()?;
    let unscaled = if text.starts_with('-') {
        -magnitude
    } else {
        magnitude
    };
    Some((unscaled, u32::try_from(fraction.len()).ok()?))
}

/// The scale must match: Iceberg records a default at the scale of its column.
fn decimal_default(
    literal: &CommandLiteral,
    precision: u8,
    column_scale: i8,
) -> Result<DefaultLiteral, DefaultRefusal> {
    use DefaultRefusal::{Form, Value};
    let form = Err(Form("a decimal number with the scale of the column"));
    let scale = u32::try_from(column_scale).map_err(|_| Value)?;
    let limit = 10i128.checked_pow(u32::from(precision)).ok_or(Value)?;
    let exact = match literal {
        CommandLiteral::Bool(_) => return form,
        CommandLiteral::Typed { type_name, .. }
            if ["real", "double"]
                .iter()
                .any(|name| type_name.eq_ignore_ascii_case(name)) =>
        {
            None
        }
        CommandLiteral::Number(text)
        | CommandLiteral::String(text)
        | CommandLiteral::Typed { value: text, .. }
            if default_number(literal).is_some() =>
        {
            exact_decimal(text)
        }
        _ => return Err(Value),
    };
    let Some((unscaled, literal_scale)) = exact else {
        let value = default_number(literal).ok_or(Value)?;
        let rounded = (value * 10f64.powi(i32::from(column_scale))).round();
        return if rounded.abs() < limit as f64 {
            form
        } else {
            Err(Value)
        };
    };
    let rounded = if literal_scale > scale {
        // A divisor beyond i128 leaves less than half a unit.
        10i128
            .checked_pow(literal_scale - scale)
            .map_or(0, |divisor| {
                let half_up = i128::from(unscaled.abs() % divisor >= divisor / 2);
                unscaled.abs() / divisor + half_up
            })
    } else {
        10i128
            .checked_pow(scale - literal_scale)
            .and_then(|factor| unscaled.abs().checked_mul(factor))
            .ok_or(Value)?
    };
    if rounded >= limit {
        return Err(Value);
    }
    if literal_scale != scale {
        return form;
    }
    Ok(DefaultLiteral::Decimal {
        unscaled,
        scale: column_scale,
    })
}

fn default_date(text: &str) -> Option<i32> {
    novarocks_functions::temporal_value::parse_date_literal_observed(text, || Ok(()))
        .ok()
        .flatten()
}

/// The type name of a typed temporal literal whose text is valid.
fn valid_temporal_default(literal: &CommandLiteral) -> Option<&'static str> {
    use novarocks_functions::temporal_value::{parse_time_literal, parse_timestamp_literal};
    let CommandLiteral::Typed { type_name, value } = literal else {
        return None;
    };
    match type_name.to_ascii_lowercase().as_str() {
        "date" => default_date(value).map(|_| "date"),
        "time" => parse_time_literal(value).ok().map(|_| "time"),
        "timestamp" => parse_timestamp_literal(value).ok().map(|_| "timestamp"),
        _ => None,
    }
}

#[cfg(test)]
mod force_drop_admission_tests {
    use super::*;
    use novarocks_connector_api::connector::*;
    use novarocks_connector_types::ConnectorObjectKind;
    use novarocks_connector_types::{
        CatalogConnectorBinding, ConnectorScanHandle, ConnectorTableHandle, LocalConnectorBinding,
        LocalConnectorBindingEpoch,
    };
    use novarocks_connector_types::{ConnectorError, ConnectorName, ConnectorViewMetadataValue};
    use std::sync::Mutex;

    struct Capability {
        descriptor: CatalogConnectorBinding,
        admitted: bool,
        exists: bool,
        views_supported: bool,
        table_count: usize,
        calls: Mutex<Vec<&'static str>>,
    }
    impl ConnectorMetadata for Capability {
        fn catalog_name(&self) -> &CatalogName {
            &self.descriptor.catalog_name
        }
        fn namespace_exists(&self, _: ConnectorNamespaceRequest) -> Result<bool, ConnectorError> {
            self.calls.lock().unwrap().push("exists");
            Ok(self.exists)
        }
        fn table_exists(&self, _: ConnectorTableRequest) -> Result<bool, ConnectorError> {
            panic!("unexpected table lookup")
        }
        fn list_tables(
            &self,
            request: ConnectorListTablesRequest,
        ) -> Result<Vec<ConnectorTableIdentity>, ConnectorError> {
            self.calls.lock().unwrap().push("tables");
            let tables = if self.table_count == 2 {
                vec!["z".to_owned(), "a".to_owned()]
            } else {
                (0..self.table_count).map(|i| format!("t{i:08}")).collect()
            };
            Ok(tables
                .into_iter()
                .map(|table| ConnectorTableIdentity {
                    catalog_name: self.descriptor.catalog_name.clone(),
                    namespace: request.namespace.namespace.clone(),
                    table: table.into(),
                })
                .collect())
        }
        fn load_table(
            &self,
            _: ConnectorTableRequest,
            _creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<'_>,
        ) -> Result<
            ConnectorTableMetadata,
            novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
        > {
            panic!("unexpected table lookup")
        }
    }
    impl ConnectorScanPlanning for Capability {
        fn catalog_name(&self) -> &CatalogName {
            &self.descriptor.catalog_name
        }
        fn begin_scan(
            &self,
            _: &ConnectorTableHandle,
            _: ConnectorBeginScanRequest,
        ) -> Result<ConnectorScan, ConnectorError> {
            panic!("unexpected scan")
        }
        fn plan_splits(
            &self,
            _: &ConnectorScanHandle,
            _: ConnectorSplitPlanningRequest,
        ) -> Result<ConnectorSplitPlanningResult, ConnectorError> {
            panic!("unexpected scan")
        }
    }
    impl ConnectorExecutionDistribution for Capability {
        fn declaration(
            &self,
            _: &ConnectorRequestContext,
        ) -> Result<LocalConnectorBinding, ConnectorError> {
            panic!("unexpected distribution")
        }
    }
    impl ConnectorCatalogMutation for Capability {
        fn descriptor(&self) -> &CatalogConnectorBinding {
            &self.descriptor
        }
        fn incarnation(&self) -> LocalConnectorBindingEpoch {
            LocalConnectorBindingEpoch::from_bytes([1; 16])
        }
        fn admit(&self, request: &ConnectorCatalogMutationRequest) -> Result<(), ConnectorError> {
            self.calls.lock().unwrap().push("admit");
            assert!(
                matches!(&request.operation, ConnectorCatalogMutationOperation::DropNamespace { namespace, .. } if namespace.namespace.as_ref() == "db")
            );
            if self.admitted {
                Ok(())
            } else {
                Err(ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    "read-only compatibility entry",
                ))
            }
        }
        fn execute(
            &self,
            _: ConnectorCatalogMutationRequest,
        ) -> Result<ExternalMutationOutcome<ConnectorCatalogMutationReceipt>, ConnectorError>
        {
            panic!("enumeration must finish before any child mutation")
        }
        fn reconcile(
            &self,
            _: ConnectorCatalogMutationReconcileRequest,
        ) -> Result<ExternalMutationOutcome<ConnectorCatalogMutationReceipt>, ConnectorError>
        {
            panic!("unexpected reconcile")
        }
    }
    impl ConnectorViewMetadata for Capability {
        fn classify_view(
            &self,
            _: ConnectorViewRequest,
        ) -> Result<Option<ConnectorObjectKind>, ConnectorError> {
            panic!("unexpected view classification")
        }

        fn list_classified_views(
            &self,
            request: ConnectorListViewsRequest,
        ) -> Result<Vec<(ConnectorViewIdentity, ConnectorObjectKind)>, ConnectorError> {
            self.list_views(request).map(|views| {
                views
                    .into_iter()
                    .map(|view| (view, ConnectorObjectKind::View))
                    .collect()
            })
        }

        fn descriptor(&self) -> &CatalogConnectorBinding {
            &self.descriptor
        }
        fn incarnation(&self) -> LocalConnectorBindingEpoch {
            LocalConnectorBindingEpoch::from_bytes([1; 16])
        }
        fn view_exists(&self, _: ConnectorViewRequest) -> Result<bool, ConnectorError> {
            panic!("unexpected view lookup")
        }
        fn load_view(
            &self,
            _: ConnectorViewRequest,
            _: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<'_>,
        ) -> Result<
            ConnectorViewMetadataValue,
            novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
        > {
            panic!("unexpected view lookup")
        }
        fn list_views(
            &self,
            request: ConnectorListViewsRequest,
        ) -> Result<Vec<ConnectorViewIdentity>, ConnectorError> {
            self.calls.lock().unwrap().push("views");
            if !self.views_supported {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    "view enumeration is unsupported",
                ));
            }
            Ok(["v2", "v1"]
                .into_iter()
                .map(|view| ConnectorViewIdentity {
                    catalog_name: self.descriptor.catalog_name.clone(),
                    namespace: request.namespace.namespace.clone(),
                    view: view.into(),
                })
                .collect())
        }
    }

    #[test]
    fn force_drop_admits_before_reads_and_keeps_complete_enumeration() {
        for (admitted, exists, views_supported, table_count) in [
            (false, true, false, 2),
            (true, false, true, 2),
            (true, true, false, 2),
            (true, true, true, 2),
            (true, true, true, 65_537),
        ] {
            let descriptor = CatalogConnectorBinding {
                connector_name: ConnectorName::parse("iceberg").unwrap(),
                catalog_name: CatalogName::parse("catalog").unwrap(),
            };
            let capability = Arc::new(Capability {
                descriptor: descriptor.clone(),
                admitted,
                exists,
                views_supported,
                table_count,
                calls: Mutex::new(Vec::new()),
            });
            let binding = ConnectorControlBinding::try_new(
                descriptor.clone(),
                LocalConnectorBindingEpoch::from_bytes([1; 16]),
                novarocks_connector_types::testkit::connector_control_runtime_id(),
                capability.clone(),
                capability.clone(),
                capability.clone(),
                Some(capability.clone()),
            )
            .unwrap()
            .try_with_view_metadata(Some(capability.clone()))
            .unwrap();
            let lease = ConnectorControlPlanningPin::new(Arc::new(binding), || {});
            let context = crate::test_support::connector_request_context(
                novarocks_resource_api::stop::StopSource::new().view(),
            )
            .unwrap();
            let result = enumerate_admitted_force_drop_children(
                &lease,
                ConnectorNamespaceIdentity {
                    catalog_name: descriptor.catalog_name,
                    namespace: "db".into(),
                },
                true,
                &context,
            );
            if !admitted {
                assert!(
                    result
                        .unwrap_err()
                        .contains("read-only compatibility entry")
                );
                assert_eq!(*capability.calls.lock().unwrap(), ["admit"]);
            } else if !exists {
                assert_eq!(result.unwrap(), None);
                assert_eq!(*capability.calls.lock().unwrap(), ["admit", "exists"]);
            } else if !views_supported {
                assert!(
                    result
                        .unwrap_err()
                        .contains("view enumeration is unsupported")
                );
                assert_eq!(
                    *capability.calls.lock().unwrap(),
                    ["admit", "exists", "tables", "views"]
                );
            } else {
                assert_eq!(
                    result.unwrap(),
                    Some((
                        if table_count == 2 {
                            vec!["a".to_string(), "z".to_string()]
                        } else {
                            (0..table_count).map(|i| format!("t{i:08}")).collect()
                        },
                        vec!["v1".to_string(), "v2".to_string()]
                    ))
                );
                assert_eq!(
                    *capability.calls.lock().unwrap(),
                    ["admit", "exists", "tables", "views"]
                );
            }
        }
    }
}

#[cfg(test)]
mod drop_table_if_exists_tests {
    struct RefuseBeforeExternalAdmission;
    impl crate::resolver::CatalogAdmission for RefuseBeforeExternalAdmission {
        fn catalog_application(&self) -> Option<&dyn crate::CatalogApplicationPort> {
            panic!("virtual DROP must not request external catalog admission")
        }
    }
    impl crate::query_catalog::CatalogServiceSource for RefuseBeforeExternalAdmission {
        fn catalog_service(&self) -> &std::sync::Arc<crate::query_catalog::QueryCatalogService> {
            panic!("virtual DROP must not enter the local table fallback")
        }
    }
    impl super::CatalogDropContext for RefuseBeforeExternalAdmission {
        fn table_protection(&self) -> &dyn crate::protection::TableProtection {
            panic!("no table mutation in this fixture")
        }
        fn connector_control(
            &self,
        ) -> &dyn novarocks_connector_api::connector::ConnectorControlRegistry {
            panic!("virtual DROP must not enter a connector")
        }
    }
    #[test]
    fn conditional_drop_cannot_hide_virtual_targets_in_the_local_fallback() {
        use novarocks_failure_types::{FailureClass, FailureProjection};
        for if_exists in [false, true] {
            for parts in [
                vec!["information_schema", "tables"],
                vec!["system", "metadata", "materialized_views"],
            ] {
                let name = novarocks_sql::semantic::ObjectName {
                    parts: parts.into_iter().map(str::to_owned).collect(),
                };
                let error = super::execute_drop_table_statement(
                    &RefuseBeforeExternalAdmission,
                    &name,
                    None,
                    "db",
                    if_exists,
                    &crate::test_support::test_request_context(),
                )
                .unwrap_err();
                assert_eq!(
                    error.failure_cause().unwrap().failure_fact().class(),
                    FailureClass::Unsupported
                );
            }
        }
    }

    #[test]
    fn non_missing_mutation_failures_preserve_the_error_without_view_io() {
        use novarocks_connector_api::connector::{
            ConnectorMutationFailure, ConnectorMutationFailureKind, ExternalMutationFinalization,
        };
        for kind in [
            ConnectorMutationFailureKind::Unsupported,
            ConnectorMutationFailureKind::Unavailable,
            ConnectorMutationFailureKind::PermissionDenied,
        ] {
            let message = "read-only compatibility entry";
            let result = super::drop_table_failure_with_view_check(
                ConnectorMutationFailure::new(kind, message),
                &ExternalMutationFinalization::Complete,
                |_| panic!("non-NotFound failure must not query a view"),
            );
            assert!(result.unwrap_err().to_string().contains(message));
        }
    }

    #[test]
    fn missing_table_mutation_with_incomplete_cleanup_preserves_the_failure() {
        use novarocks_connector_api::connector::{
            ConnectorMutationFailure, ConnectorMutationFailureKind, ExternalMutationFinalization,
        };
        let error = super::drop_table_failure_with_view_check(
            ConnectorMutationFailure::new(ConnectorMutationFailureKind::NotFound, "table missing"),
            &ExternalMutationFinalization::Failed(ConnectorMutationFailure::new(
                ConnectorMutationFailureKind::Unavailable,
                "cleanup failed",
            )),
            |_| panic!("a hint must not mask the cleanup failure"),
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("table missing"));
        assert!(error.contains("cleanup failed"));
    }

    #[test]
    fn missing_table_mutation_uses_classified_view_hints() {
        use novarocks_connector_api::connector::{
            ConnectorMutationFailure, ConnectorMutationFailureKind, ExternalMutationFinalization,
        };
        use novarocks_connector_types::ConnectorName;
        use novarocks_connector_types::{ConnectorObjectKind, ConnectorStorageTableIdentifier};
        let target = crate::resolver::ResolvedTableTarget {
            connector_name: ConnectorName::parse("iceberg").unwrap(),
            catalog: "ice".into(),
            namespace: "db".into(),
            table: "v".into(),
        };
        let materialized = ConnectorObjectKind::MaterializedView {
            storage_table: ConnectorStorageTableIdentifier {
                namespace: vec!["db".into()].into(),
                name: "storage".into(),
                catalog: None,
            },
        };
        for (kind, hint) in [
            (
                Some(ConnectorObjectKind::View),
                Some("ice.db.v is a view, use DROP VIEW"),
            ),
            (
                Some(materialized),
                Some(
                    "Table 'ice.db.v' does not exist, but a materialized view with that name exists. Did you mean DROP MATERIALIZED VIEW ice.db.v?",
                ),
            ),
            (None, None),
        ] {
            let error = super::drop_table_failure_with_view_check(
                ConnectorMutationFailure::new(
                    ConnectorMutationFailureKind::NotFound,
                    "table missing",
                ),
                &ExternalMutationFinalization::Complete,
                |original| {
                    Err(super::drop_table_view_hint(&target, kind).map_or(original, Into::into))
                },
            )
            .unwrap_err()
            .to_string();
            if let Some(hint) = hint {
                assert_eq!(error, hint);
            } else {
                assert!(error.contains("table missing"));
            }
        }
    }

    #[test]
    fn only_exact_table_binding_absence_is_a_missing_drop_target() {
        use crate::protection::StorageGuardError as IcebergMvMutationGuardError;
        use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
        assert!(
            IcebergMvMutationGuardError::TableBinding(ConnectorError::new(
                ConnectorErrorKind::NotFound,
                "opaque connector detail",
            ))
            .target_missing()
        );
        assert!(
            !IcebergMvMutationGuardError::TableBinding(ConnectorError::new(
                ConnectorErrorKind::Unavailable,
                "table not found",
            ))
            .target_missing()
        );
        assert!(
            !IcebergMvMutationGuardError::Other("unknown table: db.missing".into())
                .target_missing()
        );
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn m07_internal_opaque_domains_are_refused_before_connector_schema_admission() {
        use novarocks_catalog_types::schema::SqlType as T;
        for domain in [T::Object, T::Percentile] {
            for ty in [
                domain.clone(),
                T::Array(Box::new(domain.clone())),
                T::Map(Box::new(T::String), Box::new(domain.clone())),
                T::Struct(vec![("value".into(), domain)]),
            ] {
                assert!(super::connector_data_type(&ty).is_err());
            }
        }
        assert!(super::connector_data_type(&T::Binary).is_ok());
    }
    #[test]
    fn semantic_create_table_columns_preserve_typed_defaults() {
        use novarocks_sql::semantic::command::{CommandLiteral, TableColumnSqlCommand};
        let columns = super::lower_semantic_create_table_columns(&[
            TableColumnSqlCommand {
                name: "id".into(),
                data_type: super::SqlType::BigInt,
                nullable: None,
                default: Some(CommandLiteral::Number("3".into())),
                comment: None,
            },
            TableColumnSqlCommand {
                name: "amount".into(),
                data_type: super::SqlType::Decimal {
                    precision: 10,
                    scale: 2,
                },
                nullable: None,
                default: Some(CommandLiteral::String("12.30".into())),
                comment: None,
            },
            TableColumnSqlCommand {
                name: "payload".into(),
                data_type: super::SqlType::Binary,
                nullable: None,
                default: Some(CommandLiteral::Binary(vec![0xCA, 0xFE])),
                comment: None,
            },
        ])
        .expect("lower original typed column declarations");
        assert_eq!(columns[0].default, Some(super::DefaultLiteral::Int(3)));
        assert_eq!(
            columns[1].default,
            Some(super::DefaultLiteral::Decimal {
                unscaled: 1230,
                scale: 2
            })
        );
        assert_eq!(
            columns[2].default,
            Some(super::DefaultLiteral::Binary(vec![0xCA, 0xFE]))
        );
        let projected = columns
            .iter()
            .map(super::connector_column)
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(
            projected[0].default,
            Some(super::ConnectorDefaultValue::Int(3))
        );
        assert_eq!(
            projected[1].default,
            Some(super::ConnectorDefaultValue::Decimal {
                unscaled: 1230,
                scale: 2
            })
        );
        assert_eq!(
            projected[2].default,
            Some(super::ConnectorDefaultValue::Binary(
                bytes::Bytes::from_static(&[0xCA, 0xFE])
            ))
        );
    }

    #[test]
    fn json_create_and_alter_defaults_leave_the_connector_declaration_intact() {
        use super::{IcebergSchemaChange, SqlType};
        use novarocks_connector_types::ConnectorDataType;
        use novarocks_sql::semantic::command::{
            ColumnPositionSql, CommandLiteral, IcebergSchemaSqlChange, TableColumnSqlCommand,
        };

        for (data_type, expected) in [
            (SqlType::Json, ConnectorDataType::Json),
            (
                SqlType::Array(Box::new(SqlType::Json)),
                ConnectorDataType::Array(Box::new(ConnectorDataType::Json)),
            ),
        ] {
            let raw = Some(CommandLiteral::String("not-a-json".into()));
            let columns = super::lower_semantic_create_table_columns(&[TableColumnSqlCommand {
                name: "payload".into(),
                data_type: data_type.clone(),
                nullable: None,
                default: raw.clone(),
                comment: None,
            }])
            .expect("the connector settles whether the declaration is used");
            let column = super::connector_column(&columns[0]).unwrap();
            assert_eq!(column.data_type, expected);
            assert_eq!(column.default, None);

            let add =
                super::lower_semantic_iceberg_schema_change(&IcebergSchemaSqlChange::AddColumn {
                    path: vec!["payload".into()],
                    data_type: data_type.clone(),
                    nullable: None,
                    default: raw,
                    position: ColumnPositionSql::Default,
                })
                .unwrap();
            assert!(matches!(
                add,
                IcebergSchemaChange::AddColumn { data_type: actual, default: None, .. }
                    if actual == data_type
            ));
        }
    }

    #[test]
    fn unprepared_compound_create_requires_evaluated_property_preparation() {
        let sql = "CREATE TABLE IF NOT EXISTS ice.db.orders (id BIGINT DEFAULT 3, amount DECIMAL(10,2) DEFAULT '12.30', payload BINARY DEFAULT X'CAFE') COMMENT 'orders' WITH (partitioning = ARRAY['month(id)'], format_version = 2)";
        let statement = novarocks_query::sql::parse_single_statement(sql)
            .expect("parse original compound CREATE source");
        use novarocks_query::sql::trino_admission::{
            TrinoStatementAction, TrinoStatementPreparation, admit_trino_statement,
        };
        assert!(matches!(
            admit_trino_statement(sql, statement).unwrap(),
            TrinoStatementAction::Prepare(TrinoStatementPreparation::CreateTable(_)),
        ));
    }

    #[test]
    fn semantic_iceberg_schema_lowering_preserves_defaults_and_paths() {
        let novarocks_sql::semantic::command::IcebergTableSqlAction::Schema(change) =
            semantic_iceberg_action(
                "ALTER TABLE ice.db.orders ADD COLUMN total DECIMAL(10,2) DEFAULT '1.20' AFTER id",
            )
        else {
            panic!("expected semantic schema action");
        };
        assert_eq!(
            super::lower_semantic_iceberg_schema_change(&change).expect("lower semantic schema"),
            super::IcebergSchemaChange::AddColumn {
                parent: super::ColumnPath::root(),
                name: "total".to_string(),
                data_type: super::SqlType::Decimal {
                    precision: 10,
                    scale: 2,
                },
                default: Some(super::DefaultLiteral::Decimal {
                    unscaled: 120,
                    scale: 2,
                }),
                position: super::AddPosition::After("id".to_string()),
            }
        );

        let novarocks_sql::semantic::command::IcebergTableSqlAction::Schema(change) =
            semantic_iceberg_action(
                "ALTER TABLE ice.db.orders ADD COLUMN detail.day DATE DEFAULT 'abc'",
            )
        else {
            panic!("expected semantic schema action");
        };
        assert!(matches!(
            super::lower_semantic_iceberg_schema_change(&change).expect("lower a ROW field"),
            super::IcebergSchemaChange::AddColumn { parent, default: None, .. }
                if parent.last() == Some("detail")
        ));
    }

    #[test]
    fn column_defaults_classify_the_literal_against_the_column_type() {
        use super::{DefaultLiteral as D, SqlType};
        const VALUE: &str = "sql.admit.invalid_default_column_value";
        const ARGUMENT: &str = "sql.analyze.invalid_argument";
        let lower = |declaration: &str| {
            let action = semantic_iceberg_action(&format!(
                "ALTER TABLE ice.db.orders ADD COLUMN c {declaration}"
            ));
            let novarocks_sql::semantic::command::IcebergTableSqlAction::Schema(change) = action
            else {
                panic!("expected semantic schema action");
            };
            super::lower_semantic_iceberg_schema_change(&change)
        };

        for (declaration, expected) in [
            ("TINYINT DEFAULT -128", D::Int(-128)),
            ("INTEGER DEFAULT -7", D::Int(-7)),
            ("REAL DEFAULT 1", D::Float(1.0)),
            ("REAL DEFAULT 1.5", D::Float(1.5)),
            ("REAL DEFAULT 1E0", D::Float(1.0)),
            ("REAL DEFAULT REAL '1.5'", D::Float(1.5)),
            ("DOUBLE DEFAULT DOUBLE '1.5'", D::Float(1.5)),
            ("DOUBLE DEFAULT DECIMAL '1.5'", D::Float(1.5)),
            ("DOUBLE DEFAULT ' 1.5 '", D::Float(1.5)),
            (
                "DECIMAL(3,1) DEFAULT DECIMAL '-1.5'",
                D::Decimal {
                    unscaled: -15,
                    scale: 1,
                },
            ),
            ("DATE DEFAULT DATE '1970-01-02'", D::Date(1)),
            ("VARBINARY DEFAULT X'00FF'", D::Binary(vec![0, 255])),
            ("CHAR(2) DEFAULT 'abc'", D::String("abc".into())),
            ("BOOLEAN DEFAULT NULL", D::Null),
        ] {
            let super::IcebergSchemaChange::AddColumn { default, .. } = lower(declaration).unwrap()
            else {
                panic!("expected an added column");
            };
            assert_eq!(default, Some(expected), "{declaration}");
        }

        for (code, declarations) in [
            (
                VALUE,
                &[
                    "TINYINT DEFAULT 200",
                    "SMALLINT DEFAULT 40000",
                    "INTEGER DEFAULT 2147483648",
                    "INTEGER DEFAULT 99999999999.0",
                    "INTEGER DEFAULT 1E30",
                    "INTEGER DEFAULT 'abc'",
                    "INTEGER DEFAULT DATE '2024-01-01'",
                    "BOOLEAN DEFAULT 1",
                    "BOOLEAN DEFAULT 'true'",
                    "REAL DEFAULT 'inf'",
                    "DECIMAL(3,1) DEFAULT 99.96",
                    "DECIMAL(3,1) DEFAULT 1000",
                    "DECIMAL(3,1) DEFAULT 'NaN'",
                    "DECIMAL(3,1) DEFAULT 1E5",
                    "DATE DEFAULT 1",
                    "DATE DEFAULT DATE '2024-13-01'",
                    "DATE DEFAULT TIME '01:02:03'",
                    "TIME(6) DEFAULT DATE '2024-01-01'",
                    "TIME(6) DEFAULT 'abc'",
                    "TIMESTAMP(6) DEFAULT '2024-01-01 00:00:00'",
                    "UUID DEFAULT X'01'",
                    "VARBINARY DEFAULT 1",
                    "VARCHAR(20) DEFAULT DATE '2024-01-01'",
                    "VARCHAR DEFAULT DATE 'bad'",
                    "ARRAY(INTEGER) DEFAULT '[]'",
                    "MAP(VARCHAR, INTEGER) DEFAULT '{}'",
                    "DATE DEFAULT UNKNOWN_TYPE '1'",
                ][..],
            ),
            (
                ARGUMENT,
                &[
                    "INTEGER DEFAULT '7'",
                    "BIGINT DEFAULT 1.5",
                    "BIGINT DEFAULT 1E0",
                    "BIGINT DEFAULT BIGINT '7'",
                    "BIGINT DEFAULT DECIMAL '7'",
                    "BOOLEAN DEFAULT BOOLEAN 'true'",
                    "REAL DEFAULT TRUE",
                    "DECIMAL(3,1) DEFAULT 1",
                    "DECIMAL(3,1) DEFAULT 1.55",
                    "DECIMAL(3,1) DEFAULT 1E0",
                    "DATE DEFAULT '2024-01-01'",
                    "DATE DEFAULT TIMESTAMP '2024-01-01 00:00:00'",
                    "TIME(6) DEFAULT '01:02:03'",
                    "TIME(6) DEFAULT TIME '01:02:03+01:00'",
                    "TIMESTAMP(6) DEFAULT DATE '2024-01-01'",
                    "TIMESTAMP(6) DEFAULT TIMESTAMP '2024-01-01 00:00:00 UTC'",
                    "TIMESTAMP(6) WITH TIME ZONE DEFAULT TIMESTAMP '2024-01-01 00:00:00'",
                    "UUID DEFAULT '12345678-1234-1234-1234-123456789012'",
                    "VARBINARY DEFAULT 'abc'",
                    "VARCHAR DEFAULT 1",
                    "VARCHAR DEFAULT X'01'",
                    "VARCHAR(5) DEFAULT VARCHAR 'x'",
                    "CHAR(5) DEFAULT DATE '2024-01-01'",
                ][..],
            ),
        ] {
            for declaration in declarations {
                let error = lower(declaration).expect_err(declaration);
                assert_eq!(
                    error.user_error().unwrap().code().as_str(),
                    code,
                    "{declaration}: {error}"
                );
            }
        }

        let timestamp = lower("TIMESTAMP(6) DEFAULT TIMESTAMP '1970-01-01 00:00:00.5'").unwrap();
        assert!(matches!(
            timestamp,
            super::IcebergSchemaChange::AddColumn {
                data_type: SqlType::Temporal(_),
                default: Some(D::Temporal { .. }),
                ..
            }
        ));
    }

    fn semantic_iceberg_action(
        sql: &str,
    ) -> novarocks_sql::semantic::command::IcebergTableSqlAction {
        let statement = novarocks_query::sql::parse_single_statement(sql)
            .expect("parse semantic Iceberg command");
        let novarocks_sql_parser::ast::TrinoStatement::AddColumn(statement) = statement else {
            panic!("expected typed ADD COLUMN");
        };
        let command = novarocks_query::sql::trino_table_command::lower_trino_add_column(
            sql,
            &statement,
            &novarocks_sql::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
        let novarocks_sql::semantic::CatalogSqlCommand::AlterIcebergTable(statement) = command
        else {
            panic!("expected semantic Iceberg ALTER TABLE statement");
        };
        statement.action
    }
}

#[cfg(test)]
mod column_path_tests {
    use super::ColumnPath;

    #[test]
    fn column_path_parses_single_segment() {
        let p = ColumnPath::parse("address").unwrap();
        assert_eq!(p.segments(), &["address".to_string()]);
        assert!(!p.is_empty());
    }

    #[test]
    fn column_path_parses_dotted() {
        let p = ColumnPath::parse("address.street").unwrap();
        assert_eq!(p.segments(), &["address".to_string(), "street".to_string()]);
    }

    #[test]
    fn column_path_normalizes_case() {
        let p = ColumnPath::parse("Address.Street").unwrap();
        assert_eq!(p.segments(), &["address".to_string(), "street".to_string()]);
    }

    #[test]
    fn column_path_rejects_empty_segment() {
        assert!(ColumnPath::parse("address.").is_err());
        assert!(ColumnPath::parse(".street").is_err());
        assert!(ColumnPath::parse("").is_err());
        assert!(ColumnPath::parse("a..b").is_err());
    }

    #[test]
    fn column_path_root_is_empty() {
        assert!(ColumnPath::root().is_empty());
        assert!(ColumnPath::root().segments().is_empty());
    }

    #[test]
    fn add_position_default_constructed() {
        use super::AddPosition;
        let pos = AddPosition::Default;
        assert!(matches!(pos, AddPosition::Default));
    }

    #[test]
    fn add_position_variants_construct() {
        use super::AddPosition;
        let _ = AddPosition::First;
        let _ = AddPosition::After("col_a".to_string());
        let _ = AddPosition::Before("col_b".to_string());
    }
}
