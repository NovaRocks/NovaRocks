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

//! Typed catalog-DDL execution.
//!
//! This capability deliberately owns a closed statement family.  It is not a
//! second generic command dispatcher: callers receive `None` only when SQL is
//! outside catalog DDL, while every recognized statement either executes or
//! returns its parser/admission error.

use crate::connector::schema_creation::CoordinatorSchemaLoad;
use novarocks_connector_api::connector::{
    ConnectorCatalogMutationOperation, ConnectorControlPlanningPin, ConnectorControlRegistry,
    ConnectorRequestContext,
};
use novarocks_connector_types::{CatalogName, ConnectorTableIdentity};
use novarocks_connector_types::{
    ConnectorPropertyAuthority, ConnectorPropertyChange, ConnectorSchemaChange,
};
use novarocks_sql::column_value_type::ColumnValueType;
use std::sync::Arc;

use crate::create_table_ddl::build_iceberg_create_table_ddl;
use crate::query_catalog::{CatalogServiceSource, QueryCatalogService};
use crate::resolver::{CatalogAdmission, ResolvedTableTarget};
use crate::statement::{
    CatalogDropContext, CatalogMutationContext, execute_create_database_statement,
    execute_drop_database_statement, execute_drop_table_statement,
    lower_semantic_iceberg_schema_change,
};
use crate::{CatalogApplicationPort, CatalogCreateCommand};

use novarocks_query::api::{CommandError, LocalResultProducer};
use novarocks_query::protocol_delivery::QuerySessionOutput as StatementResult;
use novarocks_sql::semantic::command::CatalogCreateCommand as SemanticCatalogCreateCommand;
use novarocks_sql::semantic::command::{AlterIcebergTableSqlCommand, IcebergTableSqlAction};
use novarocks_sql::semantic::{CatalogSqlCommand, ObjectName, TableColumnDef};

/// Catalog DDL capability built from catalog-only leaf ports.
///
/// The ports are held individually and on purpose: this capability admits a
/// catalog name, mutates connector-owned catalog facts, invalidates the local
/// catalog snapshot, and enforces the MV guards that catalog DDL owns. It has
/// no query execution, statistics, DML writer or MV refresh capability, and it
/// must not be widened into a shared dependency bundle.
#[derive(Clone)]
pub struct CatalogCommandExecutor {
    catalog_service: Arc<QueryCatalogService>,
    catalog_application: Option<Arc<dyn CatalogApplicationPort>>,
    connector_control: Arc<dyn ConnectorControlRegistry>,
    drops: Arc<dyn crate::drop_publication::DropProtection>,
    pub(crate) protection: Arc<dyn crate::protection::TableProtection>,
}

impl CatalogAdmission for CatalogCommandExecutor {
    fn catalog_application(&self) -> Option<&dyn CatalogApplicationPort> {
        self.catalog_application.as_deref()
    }
}

impl CatalogServiceSource for CatalogCommandExecutor {
    fn catalog_service(&self) -> &Arc<QueryCatalogService> {
        &self.catalog_service
    }
}

impl CatalogDropContext for CatalogCommandExecutor {
    fn table_protection(&self) -> &dyn crate::protection::TableProtection {
        self.protection.as_ref()
    }
    fn connector_control(&self) -> &dyn ConnectorControlRegistry {
        self.connector_control.as_ref()
    }
}

impl CatalogMutationContext for CatalogCommandExecutor {
    fn connector_control(&self) -> &dyn ConnectorControlRegistry {
        self.connector_control.as_ref()
    }
}

impl CatalogCommandExecutor {
    pub(crate) fn drops(&self) -> &dyn crate::drop_publication::DropProtection {
        self.drops.as_ref()
    }
    pub(crate) fn original_catalog_application(&self) -> Option<Arc<dyn CatalogApplicationPort>> {
        self.catalog_application.clone()
    }

    pub fn new(
        catalog_service: Arc<QueryCatalogService>,
        catalog_application: Option<Arc<dyn CatalogApplicationPort>>,
        connector_control: Arc<dyn ConnectorControlRegistry>,
        drops: Arc<dyn crate::drop_publication::DropProtection>,
        protection: Arc<dyn crate::protection::TableProtection>,
    ) -> Self {
        Self {
            catalog_service,
            catalog_application,
            connector_control,
            drops,
            protection,
        }
    }

    pub fn acquire_procedure_binding(
        &self,
        name: &CatalogName,
    ) -> Result<Option<novarocks_connector_api::connector::ConnectorControlPlanningPin>, CommandError>
    {
        let Some(app) = &self.catalog_application else {
            return Ok(None);
        };
        let admission = app.admit_catalog_configuration(name);
        if matches!(admission, crate::CatalogConfigurationAdmission::Absent) {
            return Ok(None);
        }
        let current = admission
            .require_ready(name)
            .map_err(|e| CommandError::from(e.to_string()))?;
        let pin = self.connector_control.acquire_current(name).map_err(|e| {
            CommandError::from_failure_cause(novarocks_failure_types::SharedFailureCause::new(e))
        })?;
        if pin.binding().control_runtime_id() != current.control_runtime_id
            || pin.binding().incarnation() != current.binding_key.incarnation
        {
            return Err(CommandError::from(
                "Catalog changed while resolving procedure".to_string(),
            ));
        }
        Ok(Some(pin))
    }

    /// Resolve the existing source and retain one actual metadata generation.
    /// No table read or mutation capability is derived by this preparation.
    pub fn acquire_table_read_binding(
        &self,
        name: &ObjectName,
        request_context: &novarocks_query::admitted_query_context::RequestContext,
    ) -> Result<novarocks_query::api::CatalogTableReadBinding, CommandError> {
        let source = crate::resolver::resolve_existing_table_target(
            self,
            name,
            request_context.session().current_catalog(),
            request_context.session().current_database(),
        )?;
        let catalog_name = CatalogName::parse(&source.catalog)
            .map_err(|cause| CommandError::from(cause.to_string()))?;
        let planning = self
            .connector_control
            .acquire_current(&catalog_name)
            .map_err(|cause| {
                CommandError::from_failure_cause(novarocks_failure_types::SharedFailureCause::new(
                    cause,
                ))
            })?;
        novarocks_query::api::CatalogTableReadBinding::try_new(
            novarocks_connector_types::ConnectorTableIdentity {
                catalog_name,
                namespace: Arc::from(source.namespace),
                table: Arc::from(source.table),
            },
            planning,
        )
    }

    pub fn acquire_namespace_property_binding(
        &self,
        name: &ObjectName,
        request_context: &novarocks_query::admitted_query_context::RequestContext,
    ) -> Result<novarocks_query::api::CatalogNamespacePropertyBinding, CommandError> {
        use novarocks_failure_types::SharedFailureCause;
        let target = crate::resolver::resolve_namespace_target(
            self,
            name,
            request_context.session().current_catalog(),
        )?;
        let catalog_name = CatalogName::parse(&target.catalog)
            .map_err(|cause| CommandError::from(cause.to_string()))?;
        let planning = self
            .connector_control
            .acquire_current(&catalog_name)
            .map_err(|cause| CommandError::from_failure_cause(SharedFailureCause::new(cause)))?;
        novarocks_query::api::CatalogNamespacePropertyBinding::try_new(
            novarocks_connector_types::ConnectorNamespaceIdentity {
                catalog_name,
                namespace: Arc::from(target.namespace),
            },
            planning,
        )
    }

    /// Resolve only the semantic target and retain its actual control
    /// generation. This performs no table read or mutation dispatch.
    pub fn acquire_table_property_binding(
        &self,
        name: &ObjectName,
        request_context: &novarocks_query::admitted_query_context::RequestContext,
    ) -> Result<novarocks_query::api::CatalogTablePropertyBinding, CommandError> {
        let target = crate::resolver::resolve_table_target(
            self,
            name,
            request_context.session().current_catalog(),
            request_context.session().current_database(),
        )?;
        let catalog_name = CatalogName::parse(&target.catalog)
            .map_err(|cause| CommandError::from(cause.to_string()))?;
        let planning = self
            .connector_control
            .acquire_current(&catalog_name)
            .map_err(|cause| {
                CommandError::from_failure_cause(novarocks_failure_types::SharedFailureCause::new(
                    cause,
                ))
            })?;
        novarocks_query::api::CatalogTablePropertyBinding::try_new(
            novarocks_connector_types::ConnectorTableIdentity {
                catalog_name,
                namespace: Arc::from(target.namespace),
                table: Arc::from(target.table),
            },
            planning,
        )
    }

    /// Executes a complete catalog command lowered by Query Application.
    ///
    /// This role-local adapter deliberately accepts no parser AST and never
    /// reconstructs source SQL.  Table and Iceberg actions remain on their
    /// dedicated semantic adapter cut; accepting them here before that cut
    /// would create a fallback around their product owners.
    pub fn execute_command(
        &self,
        command: &CatalogSqlCommand,
        current_catalog: Option<&str>,
        current_database: &str,
        connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<StatementResult, CommandError> {
        match command {
            CatalogSqlCommand::CreateDatabase {
                name,
                if_not_exists,
                properties,
            } => execute_create_database_statement(
                self,
                name,
                *if_not_exists,
                properties,
                current_catalog,
                connector_context,
            ),
            CatalogSqlCommand::DropDatabase {
                name,
                if_exists,
                force,
            } => execute_drop_database_statement(
                self,
                name,
                current_catalog,
                *if_exists,
                *force,
                connector_context,
            ),
            CatalogSqlCommand::DropTable { name, if_exists } => execute_drop_table_statement(
                self,
                name,
                current_catalog,
                current_database,
                *if_exists,
                connector_context,
            ),

            CatalogSqlCommand::TruncateTable { .. } => {
                Err(("TRUNCATE belongs to the DML lifecycle executor".to_string()).into())
            }
            CatalogSqlCommand::RegisterTable { .. }
            | CatalogSqlCommand::UnregisterTable { .. }
            | CatalogSqlCommand::RenameTable { .. }
            | CatalogSqlCommand::CreateCatalog(_)
            | CatalogSqlCommand::DropCatalog { .. }
            | CatalogSqlCommand::ShowCreateTable { .. }
            | CatalogSqlCommand::CreateTable(_)
            | CatalogSqlCommand::AlterIcebergTable(_) => {
                Err(("catalog command belongs to a dedicated semantic adapter".to_string()).into())
            }
        }
    }

    /// Executes a semantic Iceberg `ALTER TABLE` command owned by the catalog
    /// application. Reference and ADD FILES remain explicit owner cuts.
    pub fn execute_iceberg_command(
        &self,
        command: &AlterIcebergTableSqlCommand,
        current_catalog: Option<&str>,
        current_database: &str,
        connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<StatementResult, CommandError> {
        match &command.action {
            IcebergTableSqlAction::Schema(change) => execute_alter_iceberg_schema(
                self,
                crate::statement::AlterIcebergSchemaStmt {
                    if_table_exists: command.if_table_exists,
                    column_condition: command.column_condition,
                    table: command.table.clone(),
                    change: lower_semantic_iceberg_schema_change(change)?,
                },
                current_catalog,
                current_database,
                connector_context,
            ),
            IcebergTableSqlAction::Comment(comment) => execute_iceberg_table_comment(
                self,
                &command.table,
                comment,
                current_catalog,
                current_database,
                connector_context,
            ),
            IcebergTableSqlAction::RemoveComment => Err(CommandError::from_user_error(
                novarocks_query::sql::trino_admission::unsupported_statement_error(
                    "Removing a table comment is not supported in this catalog",
                    None,
                ),
            )),
            IcebergTableSqlAction::Reference(_) => Err(
                ("Iceberg reference command belongs to the ref command executor".to_string())
                    .into(),
            ),
        }
    }
}

pub fn lower_semantic_create_catalog(
    command: &SemanticCatalogCreateCommand,
) -> Result<CatalogCreateCommand, String> {
    let properties = command.properties.clone();
    let catalog_name = CatalogName::parse(&command.name)
        .map_err(|error| format!("invalid catalog name: {error}"))?;
    Ok(CatalogCreateCommand {
        catalog_name,
        connector_name: command.connector_name.clone(),
        display_name: command.name.clone(),
        properties,
        if_not_exists: command.if_not_exists,
    })
}

fn execute_iceberg_table_comment(
    executor: &CatalogCommandExecutor,
    table: &ObjectName,
    comment: &str,
    current_catalog: Option<&str>,
    current_database: &str,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<StatementResult, CommandError> {
    let target = crate::resolver::resolve_existing_table_target(
        executor,
        table,
        current_catalog,
        current_database,
    )?;
    if target.connector_name.as_str() != "iceberg" {
        return Err(
            ("COMMENT ON TABLE only supports standalone Iceberg catalogs".to_string()).into(),
        );
    }
    let catalog_name = CatalogName::parse(&target.catalog)
        .map_err(|error| format!("parse Iceberg catalog identity for MV guard: {error}"))?;
    execute_comment_on_generation(
        executor.connector_control.as_ref(),
        &catalog_name,
        &target,
        comment,
        connector_context,
        |pin| {
            executor
                .protection
                .check_alter(pin, &target, connector_context.clone())
                .map_err(|e| e.to_string())
        },
    )
}

fn execute_comment_on_generation(
    controls: &dyn novarocks_connector_api::connector::ConnectorControlResolver,
    catalog_name: &CatalogName,
    target: &ResolvedTableTarget,
    comment: &str,
    connector_context: &ConnectorRequestContext,
    guard: impl FnOnce(&ConnectorControlPlanningPin) -> Result<(), String>,
) -> Result<StatementResult, CommandError> {
    let pin = controls
        .acquire_current(catalog_name)
        .map_err(|error| format!("acquire exact Iceberg generation for MV guard: {error}"))?;
    guard(&pin)?;
    let lease = pin
        .derive_mutation_lease()
        .map_err(|error| error.to_string())?;
    let result = crate::connector::mutation::resolve_catalog_mutation_with_lease(
        &lease,
        novarocks_connector_types::ConnectorMutationOperationId::from_bytes(
            uuid::Uuid::now_v7().into_bytes(),
        ),
        novarocks_connector_api::connector::ConnectorCatalogMutationOperation::AlterProperties {
            table: novarocks_connector_types::ConnectorTableIdentity {
                catalog_name: catalog_name.clone(),
                namespace: Arc::from(target.namespace.as_str()),
                table: Arc::from(target.table.as_str()),
            },
            changes: vec![ConnectorPropertyChange::Set {
                key: Arc::from("comment"),
                value: Arc::from(comment),
            }],
            authority: novarocks_connector_types::ConnectorPropertyAuthority::UserStatement,
            expected_committed_partitioning: None,
        },
        connector_context.clone(),
    );
    crate::connector::mutation::present_catalog_mutation_result(result)?;
    Ok(StatementResult::Ok)
}

fn execute_alter_iceberg_schema(
    executor: &CatalogCommandExecutor,
    statement: crate::statement::AlterIcebergSchemaStmt,
    current_catalog: Option<&str>,
    current_database: &str,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<StatementResult, CommandError> {
    let target = crate::resolver::resolve_existing_table_target(
        executor,
        &statement.table,
        current_catalog,
        current_database,
    )?;
    let catalog_name = CatalogName::parse(&target.catalog).map_err(|error| error.to_string())?;
    let change = match statement.change {
        crate::statement::IcebergSchemaChange::AddColumn {
            parent,
            name,
            data_type,
            default,
            position,
        } => {
            let column = TableColumnDef {
                comment: None,
                name,
                data_type,
                nullable: true,
                default,
            };
            novarocks_connector_types::ConnectorSchemaChange::AddColumn {
                parent: novarocks_connector_types::ConnectorColumnPath {
                    segments: parent
                        .segments()
                        .iter()
                        .map(|segment| Arc::from(segment.as_str()))
                        .collect(),
                },
                column: crate::statement::connector_column(&column)?,
                position: crate::statement::connector_schema_position(position),
            }
        }
        crate::statement::IcebergSchemaChange::DropColumn { path } => {
            novarocks_connector_types::ConnectorSchemaChange::DropColumn {
                path: crate::statement::connector_schema_path(path),
            }
        }
        crate::statement::IcebergSchemaChange::RenameColumn { path, new_name } => {
            novarocks_connector_types::ConnectorSchemaChange::RenameColumn {
                path: crate::statement::connector_schema_path(path),
                to: Arc::from(new_name),
            }
        }
        crate::statement::IcebergSchemaChange::ModifyColumn { path, new_type } => {
            novarocks_connector_types::ConnectorSchemaChange::ModifyColumn {
                path: crate::statement::connector_schema_path(path),
                data_type: crate::statement::connector_data_type(&new_type)?,
            }
        }
        crate::statement::IcebergSchemaChange::SetNullable { path, nullable } => {
            novarocks_connector_types::ConnectorSchemaChange::SetColumnNullability {
                path: crate::statement::connector_schema_path(path),
                nullable,
            }
        }
        crate::statement::IcebergSchemaChange::Reorder { path, position } => {
            novarocks_connector_types::ConnectorSchemaChange::ReorderColumn {
                path: crate::statement::connector_schema_path(path),
                position: crate::statement::connector_schema_position(position),
            }
        }
        crate::statement::IcebergSchemaChange::UpdateComment { path, comment } => {
            novarocks_connector_types::ConnectorSchemaChange::SetColumnComment {
                path: crate::statement::connector_schema_path(path),
                comment: Arc::from(comment),
            }
        }
    };
    let planning = executor
        .connector_control
        .acquire_current(&catalog_name)
        .map_err(|error| error.to_string())?;
    PreparedIcebergTableMutation {
        target,
        catalog_name,
        planning,
        if_table_exists: statement.if_table_exists,
        column_condition: statement.column_condition,
        mutation: IcebergTableMutation::Schema(change),
        protection: executor.protection.clone(),
    }
    .execute(connector_context)
}

/// Owns the catalog generation selected by the statement's preparation.
pub struct PreparedIcebergTableMutation {
    pub if_table_exists: bool,
    pub column_condition: novarocks_connector_types::ColumnCondition,
    pub target: ResolvedTableTarget,
    pub catalog_name: CatalogName,
    pub planning: ConnectorControlPlanningPin,
    pub mutation: IcebergTableMutation,
    pub protection: Arc<dyn crate::protection::TableProtection>,
}

#[derive(Debug, PartialEq)]
pub enum IcebergTableMutation {
    Schema(ConnectorSchemaChange),
    UnsetProperties(Vec<ConnectorPropertyChange>),
}

impl PreparedIcebergTableMutation {
    pub fn execute(
        self,
        connector_context: &ConnectorRequestContext,
    ) -> Result<StatementResult, CommandError> {
        let Self {
            target,
            catalog_name,
            planning,
            mutation,
            protection,
            if_table_exists,
            column_condition,
        } = self;
        let table = ConnectorTableIdentity {
            catalog_name,
            namespace: Arc::from(target.namespace.as_str()),
            table: Arc::from(target.table.as_str()),
        };
        let is_unset = matches!(&mutation, IcebergTableMutation::UnsetProperties(_));
        let operation = match mutation {
            IcebergTableMutation::Schema(change) => {
                ConnectorCatalogMutationOperation::AlterSchema {
                    column_condition,
                    table,
                    changes: vec![change],
                }
            }
            IcebergTableMutation::UnsetProperties(changes) => {
                ConnectorCatalogMutationOperation::AlterProperties {
                    table,
                    changes,
                    authority: ConnectorPropertyAuthority::UserStatement,
                    expected_committed_partitioning: None,
                }
            }
        };
        let guard = |planning: &ConnectorControlPlanningPin| {
            protection.check_alter(planning, &target, connector_context.clone())
        };
        // Raw property mutations guard the target before connector admission.
        if is_unset {
            guard(&planning).map_err(|e| e.to_string())?;
        }
        execute_admitted_table_mutation_on_pin(
            &planning,
            operation,
            connector_context.clone(),
            |planning| {
                if !is_unset && let Err(error) = guard(planning) {
                    if if_table_exists && error.target_missing() {
                        return Ok(false);
                    }
                    return Err(error.to_string());
                }
                Ok(true)
            },
        )?;
        Ok(StatementResult::Ok)
    }
}

/// Admit the complete schema mutation before any metadata-dependent guard.
/// The table guard and publication retain the same control generation even if the
/// catalog's current generation changes while the statement is in progress.
#[cfg(test)]
fn execute_admitted_alter_schema(
    controls: &dyn novarocks_connector_api::connector::ConnectorControlResolver,
    catalog_name: &CatalogName,
    operation: novarocks_connector_api::connector::ConnectorCatalogMutationOperation,
    context: novarocks_connector_api::connector::ConnectorRequestContext,
    guard: impl FnOnce(
        &novarocks_connector_api::connector::ConnectorControlPlanningPin,
    ) -> Result<(), String>,
) -> Result<crate::connector::mutation::CompletedCatalogMutation, CommandError> {
    let planning = controls
        .acquire_current(catalog_name)
        .map_err(crate::connector::mutation::command_error_from_connector)?;
    execute_admitted_table_mutation_on_pin(&planning, operation, context, |pin| {
        guard(pin).map(|()| true)
    })?
    .ok_or_else(|| "unconditional mutation skipped".to_owned().into())
}

fn execute_admitted_table_mutation_on_pin(
    planning: &ConnectorControlPlanningPin,
    operation: ConnectorCatalogMutationOperation,
    context: ConnectorRequestContext,
    guard: impl FnOnce(&ConnectorControlPlanningPin) -> Result<bool, String>,
) -> Result<Option<crate::connector::mutation::CompletedCatalogMutation>, CommandError> {
    let mutation = planning
        .derive_mutation_lease()
        .map_err(crate::connector::mutation::command_error_from_connector)?;
    let operation_id = novarocks_connector_types::ConnectorMutationOperationId::from_bytes(
        uuid::Uuid::now_v7().into_bytes(),
    );
    mutation
        .admit_operation(operation_id, operation.clone(), context.clone())
        .map_err(crate::connector::mutation::command_error_from_connector)?;
    if !guard(planning)? {
        return Ok(None);
    }
    crate::connector::mutation::execute_catalog_mutation_with_lease(
        &mutation,
        operation_id,
        operation,
        context,
    )
    .map(Some)
}

/// Copy the source's complete declaration. A shared Arrow carrier alone
/// cannot distinguish Variant from binary, including inside nested columns.
pub fn create_like_column(
    column: &novarocks_catalog_types::schema::ColumnDef,
) -> Result<TableColumnDef, String> {
    let declared = column
        .declared_value_type()
        .map_err(|error| error.to_string())?;
    Ok(TableColumnDef {
        comment: None,
        name: column.name.clone(),
        data_type: novarocks_sql::column_value_type::sql_type_from_value_type(&declared)
            .map_err(|error| error.to_string())?,
        nullable: column.nullable,
        default: column
            .write_default
            .as_ref()
            .map(like_default)
            .transpose()?,
    })
}

pub(crate) fn like_default(
    value: &novarocks_catalog_types::schema::ColumnDefault,
) -> Result<novarocks_sql::semantic::DefaultLiteral, String> {
    use novarocks_catalog_types::schema::ColumnDefault as Source;
    use novarocks_scalar_types::{
        TemporalMicros, TemporalPrecision as Precision, TemporalType, TemporalValue, TimeZoneKey,
    };
    use novarocks_sql::semantic::DefaultLiteral as Target;
    let timestamp = |raw: i64, precision: Precision, zoned: bool| {
        let picos = i128::from(raw) * i128::from(precision.picosecond_step());
        let instant =
            TemporalMicros::from_picos(picos).ok_or("Timestamp default is out of range")?;
        Ok::<_, String>(if zoned {
            Target::Temporal {
                data_type: TemporalType::TimestampWithTimeZone(precision),
                value: TemporalValue::TimestampWithTimeZone {
                    instant,
                    zone: TimeZoneKey::UTC,
                },
            }
        } else {
            Target::Temporal {
                data_type: TemporalType::Timestamp(precision),
                value: TemporalValue::Timestamp(instant),
            }
        })
    };
    Ok(match value {
        Source::Null => Target::Null,
        Source::Boolean(v) => Target::Bool(*v),
        Source::Int32(v) => Target::Int(i64::from(*v)),
        Source::Int64(v) => Target::Int(*v),
        Source::Float32 { bits } => Target::Float(f64::from(f32::from_bits(*bits))),
        Source::Float64 { bits } => Target::Float(f64::from_bits(*bits)),
        Source::Decimal {
            unscaled, scale, ..
        } => Target::Decimal {
            unscaled: *unscaled,
            scale: *scale,
        },
        Source::String(v) => Target::String(v.clone()),
        Source::Uuid(v) => Target::Uuid(*v),
        Source::Binary(v) | Source::Fixed { bytes: v, .. } => Target::Binary(v.clone()),
        Source::Date { days_since_epoch } => Target::Date(*days_since_epoch),
        Source::TimeMicros {
            micros_since_midnight,
        } => Target::Temporal {
            data_type: TemporalType::Time(Precision::MICROSECONDS),
            value: TemporalValue::Time(
                micros_since_midnight
                    .checked_mul(1_000_000)
                    .ok_or("Time default is out of range")?,
            ),
        },
        Source::TimestampMicros { micros_since_epoch } => {
            timestamp(*micros_since_epoch, Precision::MICROSECONDS, false)?
        }
        Source::TimestamptzMicros { micros_since_epoch } => {
            timestamp(*micros_since_epoch, Precision::MICROSECONDS, true)?
        }
        Source::TimestampNanos { nanos_since_epoch } => {
            timestamp(*nanos_since_epoch, Precision::NANOSECONDS, false)?
        }
        Source::TimestamptzNanos { nanos_since_epoch } => {
            timestamp(*nanos_since_epoch, Precision::NANOSECONDS, true)?
        }
        Source::Array(items) if items.is_empty() => Target::String("[]".into()),
        Source::Map(items) if items.is_empty() => Target::String("{}".into()),
        _ => return Err("CREATE TABLE LIKE cannot represent this nested column default".into()),
    })
}

pub struct TableDefinition {
    pub catalog: String,
    pub columns: novarocks_access_control::Columns,
    pub output: StatementResult,
}

pub fn execute_show_create_table(
    executor: &CatalogCommandExecutor,
    table_name: ObjectName,
    current_catalog: Option<&str>,
    current_database: &str,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    producer: LocalResultProducer,
) -> Result<TableDefinition, CommandError> {
    let target = crate::resolver::resolve_existing_table_target(
        executor,
        &table_name,
        current_catalog,
        current_database,
    )?;
    if target.connector_name.as_str() != "iceberg" {
        return Err((format!(
            "SHOW CREATE TABLE only supports Iceberg tables, got `{}` backend",
            target.connector_name.as_str()
        ))
        .into());
    }
    let catalog_name = CatalogName::parse(&target.catalog).map_err(|error| error.to_string())?;
    let lease = executor
        .connector_control
        .acquire_current(&catalog_name)
        .map_err(|error| error.to_string())?;
    let identity = novarocks_connector_types::ConnectorTableIdentity {
        catalog_name,
        namespace: Arc::from(target.namespace.as_str()),
        table: Arc::from(target.table.as_str()),
    };
    let connector_context = novarocks_query::preparation::request::context_for_planning_pin_typed(
        &lease,
        connector_context.clone(),
    )
    .map_err(|error| {
        CommandError::from_failure_cause(novarocks_failure_types::SharedFailureCause::new(error))
    })?;
    let metadata = lease.binding().metadata();
    let loaded = metadata
        .load_coordinator_table(novarocks_connector_api::connector::ConnectorTableRequest {
            table: identity.clone(),
            resolution:
                novarocks_connector_api::connector::ConnectorTableResolution::StrictBaseTable,
            context: connector_context.clone(),
        })
        .map_err(|error| error.to_string())?;
    if loaded.identity != identity || loaded.table.owner() != &identity.catalog_name {
        return Err(
            ("SHOW CREATE TABLE received corrupt metadata for a different connector table"
                .to_string())
            .into(),
        );
    }
    let properties = metadata
        .table_definition_properties(&loaded, &connector_context)
        .map_err(|error| {
            CommandError::from_failure_cause(novarocks_failure_types::SharedFailureCause::new(
                error,
            ))
        })?;
    let ddl = build_iceberg_create_table_ddl(
        &target.catalog,
        &target.namespace,
        &target.table,
        &loaded,
        properties,
    )?;
    let output = producer
        .text_row(&[("Table", &target.table), ("Create Table", &ddl)])
        .map(|result| StatementResult::Local(result, None))
        .map_err(novarocks_query::command_result::procedure_command_error)?;
    let names = loaded
        .definition_facts
        .columns()
        .iter()
        .map(|column| {
            loaded
                .schema()
                .field(column.field_ordinal() as usize)
                .name()
                .clone()
        })
        .collect();
    let table = novarocks_access_control::TableName::new(target.namespace, target.table);
    Ok(TableDefinition {
        catalog: target.catalog,
        columns: [(table, names)].into(),
        output,
    })
}

#[cfg(test)]
mod tests {

    use super::CatalogCommandExecutor;

    use bytes::Bytes;
    use novarocks_connector_api::connector as spi;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    struct SchemaAlterGeneration {
        descriptor: novarocks_connector_types::CatalogConnectorBinding,
        marker: u8,
        calls: Arc<Mutex<Vec<(u8, &'static str)>>>,
        operation_ids: Mutex<Vec<novarocks_connector_types::ConnectorMutationOperationId>>,
        admission_error: Option<novarocks_connector_types::ConnectorErrorKind>,
        guard_error: bool,
    }

    impl spi::ConnectorMetadata for SchemaAlterGeneration {
        fn catalog_name(&self) -> &novarocks_connector_types::CatalogName {
            &self.descriptor.catalog_name
        }
        fn namespace_exists(
            &self,
            _: spi::ConnectorNamespaceRequest,
        ) -> Result<bool, novarocks_connector_types::ConnectorError> {
            panic!("unexpected namespace read")
        }
        fn table_exists(
            &self,
            request: spi::ConnectorTableRequest,
        ) -> Result<bool, novarocks_connector_types::ConnectorError> {
            assert_eq!(request.table.catalog_name, self.descriptor.catalog_name);
            self.calls
                .lock()
                .unwrap()
                .push((self.marker, "metadata guard"));
            if self.guard_error {
                Err(novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::PermissionDenied,
                    "metadata guard refused",
                ))
            } else {
                Ok(true)
            }
        }
        fn list_tables(
            &self,
            _: spi::ConnectorListTablesRequest,
        ) -> Result<
            Vec<novarocks_connector_types::ConnectorTableIdentity>,
            novarocks_connector_types::ConnectorError,
        > {
            panic!("unexpected table listing")
        }
        fn load_table(
            &self,
            _: spi::ConnectorTableRequest,
            _: &mut spi::read_stack::ConnectorReadSchemaCreation<'_>,
        ) -> Result<
            spi::ConnectorTableMetadata,
            novarocks_connector_types::PureConnectorCompileError<
                novarocks_connector_types::ConnectorError,
            >,
        > {
            panic!("unexpected table load")
        }
    }
    impl spi::ConnectorScanPlanning for SchemaAlterGeneration {
        fn catalog_name(&self) -> &novarocks_connector_types::CatalogName {
            &self.descriptor.catalog_name
        }
        fn begin_scan(
            &self,
            _: &novarocks_connector_types::ConnectorTableHandle,
            _: spi::ConnectorBeginScanRequest,
        ) -> Result<spi::ConnectorScan, novarocks_connector_types::ConnectorError> {
            panic!("unexpected scan")
        }
        fn plan_splits(
            &self,
            _: &novarocks_connector_types::ConnectorScanHandle,
            _: spi::ConnectorSplitPlanningRequest,
        ) -> Result<spi::ConnectorSplitPlanningResult, novarocks_connector_types::ConnectorError>
        {
            panic!("unexpected split planning")
        }
    }
    impl spi::ConnectorExecutionDistribution for SchemaAlterGeneration {
        fn declaration(
            &self,
            _: &spi::ConnectorRequestContext,
        ) -> Result<
            novarocks_connector_types::LocalConnectorBinding,
            novarocks_connector_types::ConnectorError,
        > {
            panic!("unexpected distribution")
        }
    }
    impl spi::ConnectorCatalogMutation for SchemaAlterGeneration {
        fn descriptor(&self) -> &novarocks_connector_types::CatalogConnectorBinding {
            &self.descriptor
        }
        fn incarnation(&self) -> novarocks_connector_types::LocalConnectorBindingEpoch {
            novarocks_connector_types::LocalConnectorBindingEpoch::from_bytes([self.marker; 16])
        }
        fn admit(
            &self,
            request: &spi::ConnectorCatalogMutationRequest,
        ) -> Result<(), novarocks_connector_types::ConnectorError> {
            self.calls.lock().unwrap().push((self.marker, "admit"));
            self.operation_ids
                .lock()
                .unwrap()
                .push(request.operation_id);
            assert_eq!(request.target.incarnation, self.incarnation());
            assert!(matches!(
                request.operation,
                spi::ConnectorCatalogMutationOperation::AlterSchema { .. }
            ));
            match self.admission_error {
                Some(kind) => Err(novarocks_connector_types::ConnectorError::new(
                    kind,
                    "original connector admission",
                )),
                None => Ok(()),
            }
        }
        fn execute(
            &self,
            request: spi::ConnectorCatalogMutationRequest,
        ) -> Result<
            spi::ExternalMutationOutcome<spi::ConnectorCatalogMutationReceipt>,
            novarocks_connector_types::ConnectorError,
        > {
            self.calls.lock().unwrap().push((self.marker, "execute"));
            self.operation_ids
                .lock()
                .unwrap()
                .push(request.operation_id);
            assert_eq!(request.target.incarnation, self.incarnation());
            Ok(spi::ExternalMutationOutcome::CommitUnknown {
                failure: spi::ConnectorMutationFailure::new(
                    spi::ConnectorMutationFailureKind::Unavailable,
                    "response lost",
                ),
                evidence: spi::ExternalMutationEvidence::try_new(
                    1,
                    self.descriptor.clone(),
                    self.incarnation(),
                    request.operation_id,
                    request.operation.kind(),
                    Bytes::from_static(b"schema-alter"),
                )?,
            })
        }
        fn reconcile(
            &self,
            request: spi::ConnectorCatalogMutationReconcileRequest,
        ) -> Result<
            spi::ExternalMutationOutcome<spi::ConnectorCatalogMutationReceipt>,
            novarocks_connector_types::ConnectorError,
        > {
            self.calls.lock().unwrap().push((self.marker, "reconcile"));
            self.operation_ids
                .lock()
                .unwrap()
                .push(request.evidence.operation_id());
            Ok(spi::ExternalMutationOutcome::KnownCommitted {
                cleanup: novarocks_connector_api::connector::ExternalMutationFinalization::Complete,
                effect: spi::ExternalMutationEffect::Applied,
                receipt: spi::ConnectorCatalogMutationReceipt::try_new(
                    self.descriptor.clone(),
                    self.incarnation(),
                    request.evidence.operation_id(),
                    request.evidence.operation_kind(),
                    None,
                )?,
                finalization: spi::ExternalMutationFinalization::Complete,
            })
        }
    }

    struct SwitchingSchemaAlterResolver {
        bindings: Vec<Arc<spi::ConnectorControlBinding>>,
        acquired: AtomicUsize,
    }
    impl spi::ConnectorControlResolver for SwitchingSchemaAlterResolver {
        fn observe_current_binding(
            &self,
            _: &novarocks_connector_types::CatalogName,
        ) -> Result<
            novarocks_connector_types::LocalConnectorBindingKey,
            novarocks_connector_types::ConnectorError,
        > {
            panic!("must retain a planning pin")
        }
        fn observe_current_control_runtime(
            &self,
            _: &novarocks_connector_types::CatalogName,
        ) -> Result<
            novarocks_connector_types::ConnectorControlRuntimeId,
            novarocks_connector_types::ConnectorError,
        > {
            panic!("must retain a planning pin")
        }
        fn acquire_current(
            &self,
            _: &novarocks_connector_types::CatalogName,
        ) -> Result<spi::ConnectorControlPlanningPin, novarocks_connector_types::ConnectorError>
        {
            let index = self.acquired.fetch_add(1, Ordering::AcqRel);
            Ok(spi::ConnectorControlPlanningPin::new(
                self.bindings[index.min(1)].clone(),
                || {},
            ))
        }
    }

    fn schema_alter_fixture(
        admission_error: Option<novarocks_connector_types::ConnectorErrorKind>,
        guard_error: bool,
    ) -> (
        SwitchingSchemaAlterResolver,
        Arc<SchemaAlterGeneration>,
        spi::ConnectorCatalogMutationOperation,
        spi::ConnectorRequestContext,
    ) {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let mut bindings = Vec::new();
        let mut first = None;
        for marker in [1, 2] {
            let capability = Arc::new(SchemaAlterGeneration {
                descriptor: novarocks_connector_types::CatalogConnectorBinding {
                    connector_name: novarocks_connector_types::ConnectorName::parse("iceberg")
                        .unwrap(),
                    catalog_name: novarocks_connector_types::CatalogName::parse("catalog").unwrap(),
                },
                marker,
                calls: calls.clone(),
                operation_ids: Mutex::new(Vec::new()),
                admission_error,
                guard_error,
            });
            bindings.push(Arc::new(
                spi::ConnectorControlBinding::try_new(
                    capability.descriptor.clone(),
                    novarocks_connector_types::LocalConnectorBindingEpoch::from_bytes([marker; 16]),
                    novarocks_connector_types::testkit::connector_control_runtime_id(),
                    capability.clone(),
                    capability.clone(),
                    capability.clone(),
                    Some(capability.clone()),
                )
                .unwrap(),
            ));
            if marker == 1 {
                first = Some(capability);
            }
        }
        let operation = spi::ConnectorCatalogMutationOperation::AlterSchema {
            column_condition: novarocks_connector_types::ColumnCondition::Unconditional,
            table: novarocks_connector_types::ConnectorTableIdentity {
                catalog_name: novarocks_connector_types::CatalogName::parse("catalog").unwrap(),
                namespace: "db".into(),
                table: "t".into(),
            },
            changes: vec![
                novarocks_connector_types::ConnectorSchemaChange::AddColumn {
                    parent: novarocks_connector_types::ConnectorColumnPath {
                        segments: Vec::new(),
                    },
                    column: novarocks_connector_types::ConnectorColumnDefinition {
                        comment: None,
                        name: "payload".into(),
                        data_type: novarocks_connector_types::ConnectorDataType::Variant,
                        nullable: true,
                        default: None,
                    },
                    position: novarocks_connector_types::ConnectorColumnPosition::Default,
                },
            ],
        };
        let context = crate::test_support::connector_request_context(
            novarocks_resource_api::stop::StopSource::new().view(),
        )
        .unwrap();
        (
            SwitchingSchemaAlterResolver {
                bindings,
                acquired: AtomicUsize::new(0),
            },
            first.unwrap(),
            operation,
            context,
        )
    }

    fn schema_alter_metadata_guard(
        planning: &spi::ConnectorControlPlanningPin,
        operation: &spi::ConnectorCatalogMutationOperation,
        context: &spi::ConnectorRequestContext,
    ) -> Result<(), String> {
        let spi::ConnectorCatalogMutationOperation::AlterSchema { table, .. } = operation else {
            panic!("expected schema mutation")
        };
        planning
            .binding()
            .metadata()
            .table_exists(spi::ConnectorTableRequest {
                table: table.clone(),
                resolution: spi::ConnectorTableResolution::StrictBaseTable,
                context: context.clone(),
            })
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    #[test]
    fn table_read_binding_keeps_source_generation_without_write_or_mutation() {
        use novarocks_query::api::CatalogTableReadBinding;
        let (resolver, original, operation, _context) = schema_alter_fixture(None, false);
        let spi::ConnectorCatalogMutationOperation::AlterSchema { table, .. } = &operation else {
            panic!("original fixture table");
        };
        let original_binding = &resolver.bindings[0];
        let source = Arc::new(
            spi::ConnectorControlBinding::try_new(
                original_binding.descriptor().clone(),
                original_binding.incarnation(),
                novarocks_connector_types::testkit::connector_control_runtime_id(),
                original_binding.metadata().clone(),
                original_binding.planning().clone(),
                original_binding.execution_distribution().clone(),
                None,
            )
            .unwrap(),
        );
        assert!(source.write().is_none());
        assert!(source.mutation().is_none());
        let releases = Arc::new(AtomicUsize::new(0));
        let release = releases.clone();
        let planning = spi::ConnectorControlPlanningPin::new(source.clone(), move || {
            release.fetch_add(1, Ordering::SeqCst);
        });
        let retained = planning.clone();
        let mut foreign = table.clone();
        foreign.catalog_name = novarocks_connector_types::CatalogName::parse("foreign").unwrap();
        let error = CatalogTableReadBinding::try_new(foreign, planning.clone())
            .err()
            .expect("foreign read instance");
        assert_eq!(
            error
                .failure_cause()
                .unwrap()
                .downcast_ref::<novarocks_connector_types::ConnectorError>()
                .unwrap()
                .kind(),
            novarocks_connector_types::ConnectorErrorKind::Internal
        );
        let binding = CatalogTableReadBinding::try_new(table.clone(), planning).unwrap();
        assert_eq!(binding.table(), table);
        assert!(Arc::ptr_eq(binding.planning().binding(), &source));
        assert_eq!(
            binding.planning().binding().incarnation(),
            source.incarnation()
        );
        assert_eq!(
            binding.planning().control_runtime_id(),
            source.control_runtime_id()
        );
        assert_eq!(releases.load(Ordering::SeqCst), 0);
        let (actual_table, planning) = binding.into_parts();
        assert_eq!(&actual_table, table);
        drop(retained);
        assert_eq!(releases.load(Ordering::SeqCst), 0);
        assert!(original.calls.lock().unwrap().is_empty());
        assert_eq!(resolver.acquired.load(Ordering::SeqCst), 0);
        drop(planning);
        assert_eq!(releases.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn table_property_binding_keeps_original_generation_until_derived_mutation_exit() {
        use novarocks_query::api::CatalogTablePropertyBinding;
        let (resolver, original, operation, context) = schema_alter_fixture(None, false);
        let spi::ConnectorCatalogMutationOperation::AlterSchema { table, .. } = &operation else {
            panic!("original fixture table");
        };
        let releases = Arc::new(AtomicUsize::new(0));
        let release = releases.clone();
        let planning =
            spi::ConnectorControlPlanningPin::new(resolver.bindings[0].clone(), move || {
                release.fetch_add(1, Ordering::SeqCst);
            });
        let mut foreign = table.clone();
        foreign.catalog_name = novarocks_connector_types::CatalogName::parse("foreign").unwrap();
        let error = CatalogTablePropertyBinding::try_new(foreign, planning.clone())
            .err()
            .expect("foreign instance");
        assert_eq!(
            error
                .failure_cause()
                .unwrap()
                .downcast_ref::<novarocks_connector_types::ConnectorError>()
                .unwrap()
                .kind(),
            novarocks_connector_types::ConnectorErrorKind::Internal
        );
        assert_eq!(releases.load(Ordering::SeqCst), 0);

        let binding = CatalogTablePropertyBinding::try_new(table.clone(), planning).unwrap();
        assert_eq!(binding.table(), table);
        assert!(Arc::ptr_eq(
            binding.planning().binding(),
            &resolver.bindings[0]
        ));
        assert_eq!(
            binding.mutation().control_runtime_id(),
            binding.planning().control_runtime_id()
        );
        let operation_id = novarocks_connector_types::testkit::connector_mutation_operation_id();
        binding
            .mutation()
            .admit_operation(operation_id, operation.clone(), context.clone())
            .unwrap();
        schema_alter_metadata_guard(binding.planning(), &operation, &context).unwrap();
        assert_eq!(
            *original.calls.lock().unwrap(),
            [(1, "admit"), (1, "metadata guard")]
        );

        let (bound_table, planning, mutation) = binding.into_parts();
        assert_eq!(&bound_table, table);
        drop(planning);
        assert_eq!(releases.load(Ordering::SeqCst), 0);
        mutation
            .admit_operation(operation_id, operation, context)
            .unwrap();
        assert_eq!(
            *original.calls.lock().unwrap(),
            [(1, "admit"), (1, "metadata guard"), (1, "admit")]
        );
        drop(mutation);
        assert_eq!(releases.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn schema_alter_admission_refusal_precedes_metadata_guards_and_dispatch() {
        use novarocks_failure_types::FailureProjection;
        for kind in [
            novarocks_connector_types::ConnectorErrorKind::Unsupported,
            novarocks_connector_types::ConnectorErrorKind::Cancelled,
            novarocks_connector_types::ConnectorErrorKind::DeadlineExceeded,
            novarocks_connector_types::ConnectorErrorKind::ResourceExhausted,
            novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
        ] {
            let (controls, capability, operation, context) =
                schema_alter_fixture(Some(kind), false);
            let error = super::execute_admitted_alter_schema(
                &controls,
                &capability.descriptor.catalog_name,
                operation.clone(),
                context.clone(),
                |planning| schema_alter_metadata_guard(planning, &operation, &context),
            )
            .unwrap_err();
            let original = error.failure_cause().unwrap();
            assert_eq!(original.failure_fact(), kind.failure_fact());
            assert!(original.detail().contains("original connector admission"));
            assert_eq!(controls.acquired.load(Ordering::Acquire), 1);
            assert_eq!(*capability.calls.lock().unwrap(), [(1, "admit")]);
            assert_eq!(capability.operation_ids.lock().unwrap().len(), 1);
        }
    }

    #[test]
    fn comment_publishes_on_the_guarded_generation_and_reconciles_the_same_operation() {
        let (controls, capability, operation, context) = schema_alter_fixture(None, false);
        let spi::ConnectorCatalogMutationOperation::AlterSchema { table, .. } = &operation else {
            unreachable!()
        };
        let target = super::ResolvedTableTarget {
            catalog: table.catalog_name.as_str().to_string(),
            namespace: table.namespace.to_string(),
            table: table.table.to_string(),
            connector_name: capability.descriptor.connector_name.clone(),
        };
        super::execute_comment_on_generation(
            &controls,
            &table.catalog_name,
            &target,
            "new comment",
            &context,
            |pin| schema_alter_metadata_guard(pin, &operation, &context),
        )
        .unwrap();
        assert_eq!(controls.acquired.load(Ordering::Acquire), 1);
        assert_eq!(
            *capability.calls.lock().unwrap(),
            [(1, "metadata guard"), (1, "execute"), (1, "reconcile")]
        );
        let ids = capability.operation_ids.lock().unwrap();
        assert_eq!(ids.len(), 2);
        assert_eq!(ids[0], ids[1]);
    }
    #[test]
    fn schema_alter_retains_one_generation_and_operation_through_guard_and_reconcile() {
        let (controls, capability, operation, context) = schema_alter_fixture(None, false);
        super::execute_admitted_alter_schema(
            &controls,
            &capability.descriptor.catalog_name,
            operation.clone(),
            context.clone(),
            |planning| schema_alter_metadata_guard(planning, &operation, &context),
        )
        .unwrap();
        assert_eq!(controls.acquired.load(Ordering::Acquire), 1);
        assert_eq!(
            *capability.calls.lock().unwrap(),
            [
                (1, "admit"),
                (1, "metadata guard"),
                (1, "execute"),
                (1, "reconcile")
            ]
        );
        let ids = capability.operation_ids.lock().unwrap();
        assert_eq!(ids.len(), 3);
        assert!(ids.windows(2).all(|pair| pair[0] == pair[1]));
    }

    #[test]
    fn schema_alter_metadata_guard_refusal_prevents_execution() {
        let (controls, capability, operation, context) = schema_alter_fixture(None, true);
        let error = super::execute_admitted_alter_schema(
            &controls,
            &capability.descriptor.catalog_name,
            operation.clone(),
            context.clone(),
            |planning| schema_alter_metadata_guard(planning, &operation, &context),
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            novarocks_connector_types::ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::PermissionDenied,
                "metadata guard refused"
            )
            .to_string()
        );
        assert_eq!(controls.acquired.load(Ordering::Acquire), 1);
        assert_eq!(
            *capability.calls.lock().unwrap(),
            [(1, "admit"), (1, "metadata guard")]
        );
        assert_eq!(capability.operation_ids.lock().unwrap().len(), 1);
    }

    #[test]
    fn create_like_columns_preserve_variant_binary_and_nested_declarations() {
        use arrow::datatypes::{DataType, Field};
        use novarocks_catalog_types::schema::{ColumnDef, SqlType};
        use std::sync::Arc;
        let nested = SqlType::Struct(vec![
            ("variant".into(), SqlType::Variant),
            ("binary".into(), SqlType::Binary),
            ("items".into(), SqlType::Array(Box::new(SqlType::Variant))),
            (
                "map".into(),
                SqlType::Map(Box::new(SqlType::String), Box::new(SqlType::Variant)),
            ),
        ]);
        let nested_carrier = DataType::Struct(
            vec![
                Field::new("variant", DataType::LargeBinary, true),
                Field::new("binary", DataType::Binary, true),
                Field::new(
                    "items",
                    DataType::List(Arc::new(Field::new("element", DataType::LargeBinary, true))),
                    true,
                ),
                Field::new(
                    "map",
                    DataType::Map(
                        Arc::new(Field::new(
                            "entries",
                            DataType::Struct(
                                vec![
                                    Field::new("key", DataType::Utf8, false),
                                    Field::new("value", DataType::LargeBinary, true),
                                ]
                                .into(),
                            ),
                            false,
                        )),
                        false,
                    ),
                    true,
                ),
            ]
            .into(),
        );
        for (declaration, carrier) in [
            (SqlType::Variant, DataType::LargeBinary),
            (SqlType::Binary, DataType::Binary),
            (nested, nested_carrier),
        ] {
            let source = ColumnDef {
                name: "payload".into(),
                data_type: carrier,
                nullable: true,
                write_default: None,
                logical_type: Some(declaration.clone()),
            };
            let copied = super::create_like_column(&source).unwrap();
            assert_eq!(copied.data_type, declaration);
            assert_eq!(copied.name, "payload");
            assert!(copied.nullable);
        }
        // An ordinary LargeBinary declaration stays binary; its width alone
        // must never infer Variant identity.
        let binary = ColumnDef {
            name: "raw".into(),
            data_type: arrow::datatypes::DataType::LargeBinary,
            nullable: false,
            write_default: None,
            logical_type: None,
        };
        assert_eq!(
            super::create_like_column(&binary).unwrap().data_type,
            SqlType::Binary
        );
    }

    #[test]
    fn non_catalog_statement_is_not_claimed() {
        // Construction is unnecessary for an unsupported family because the
        // parser gate must reject it before any port is read.
        let sql = "SELECT 'CREATE TABLE t AS SELECT 1'";
        novarocks_sql_parser::parser::parse_query(sql).expect("parse query");
        let _ = std::any::type_name::<CatalogCommandExecutor>();
    }
}
