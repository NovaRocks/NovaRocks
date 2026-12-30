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

//! Connector-side DDL runs as a single operation on the original catalog
//! generation. In particular CASCADE is not expanded into child statements.
use super::{MutationBinding, PreparedTableMutationInput, prepare_mutation_owned};
use crate::command::CatalogCommandExecutor;
use novarocks_connector_api::connector::{
    ConnectorCatalogMutationOperation as Op, ConnectorDropTableDataDisposition,
};
use novarocks_connector_types::{
    ConnectorColumnDefinition, ConnectorColumnPath, ConnectorColumnPosition,
    ConnectorMutationOperationId, ConnectorPropertyAuthority, ConnectorPropertyChange,
    ConnectorSchemaChange, ConnectorTableIdentity, DropPolicy,
};
use novarocks_query::{
    admitted_query_context::RequestContext,
    api::{CommandContext, CommandError, CommandErrorKind},
    session_control::GovernedStatementAction,
};
use novarocks_sql::semantic::{
    CatalogSqlCommand as Command,
    command::{
        ColumnPositionSql, IcebergSchemaSqlChange as Change, IcebergTableSqlAction as Alter,
    },
};
use std::sync::Arc;

fn unsupported(message: &str) -> CommandError {
    CommandError::new(CommandErrorKind::Unsupported, message.to_string())
}
fn policy(if_exists: bool) -> DropPolicy {
    if if_exists {
        DropPolicy::NoOpIfMissing
    } else {
        DropPolicy::FailIfMissing
    }
}

pub(crate) fn prepare_direct(
    executor: &CatalogCommandExecutor,
    command: &Command,
    request: &RequestContext,
    context: &CommandContext,
) -> Result<Option<Box<dyn GovernedStatementAction>>, CommandError> {
    let (binding, operation) = match command {
        Command::DropDatabase {
            name,
            if_exists,
            force,
        } => {
            if request.session().current_catalog().is_none() && name.parts.len() == 1 {
                return Ok(None);
            }
            let binding = executor.acquire_namespace_property_binding(name, request)?;
            if !binding.mutation().direct_ddl() {
                return Ok(None);
            }
            let op = Op::DropNamespace {
                namespace: binding.namespace().clone(),
                policy: policy(*if_exists),
                cascade: *force,
            };
            (MutationBinding::Namespace(binding), op)
        }
        _ => {
            let name = match command {
                Command::DropTable { name, .. } | Command::RenameTable { name, .. } => name,
                Command::AlterIcebergTable(node)
                    if !matches!(&node.action, Alter::Reference(_)) =>
                {
                    &node.table
                }
                _ => return Ok(None),
            };
            if request.session().current_catalog().is_none()
                && name.parts.len() <= 2
                && matches!(command, Command::DropTable { .. })
            {
                return Ok(None);
            }
            let binding = executor.acquire_table_property_binding(name, request)?;
            if !binding.mutation().direct_ddl() {
                return Ok(None);
            }
            let op = table_operation(command, binding.table().clone())?;
            (MutationBinding::Table(binding), op)
        }
    };
    let original = binding.mutation().operation_request(
        ConnectorMutationOperationId::from_bytes(uuid::Uuid::now_v7().into_bytes()),
        operation,
        context.connector_context().clone(),
    );
    let prepared = PreparedTableMutationInput::checked(binding, original)?;
    let action = prepare_mutation_owned(
        prepared,
        None,
        context.clone(),
        None,
        request.execution().cancellation().clone(),
        None,
    )?;
    Ok(Some(Box::new(action)))
}

fn table_operation(command: &Command, table: ConnectorTableIdentity) -> Result<Op, CommandError> {
    match command {
        Command::DropTable { if_exists, .. } => Ok(Op::DropTable {
            table,
            policy: policy(*if_exists),
            data_disposition: ConnectorDropTableDataDisposition::Purge,
            managed: None,
        }),
        Command::RenameTable {
            target, if_exists, ..
        } => {
            let destination = novarocks_catalog_types::naming::resolve_catalog_table_name(
                &target.parts,
                Some(table.catalog_name.as_str()),
                &table.namespace,
            )?;
            if destination.catalog != table.catalog_name.as_str() {
                return Err(unsupported("Table rename across catalogs is not supported"));
            }
            crate::resolver::require_external_target(&destination.catalog, &destination.namespace)?;
            let target = ConnectorTableIdentity {
                catalog_name: table.catalog_name.clone(),
                namespace: destination.namespace.into(),
                table: destination.table.into(),
            };
            Ok(Op::RenameTable {
                table,
                target,
                if_exists: *if_exists,
            })
        }
        Command::AlterIcebergTable(node) => match &node.action {
            Alter::Schema(_) if node.if_table_exists => Err(unsupported(
                "Conditional ALTER TABLE is not supported in this catalog",
            )),
            Alter::Schema(change) => Ok(Op::AlterSchema {
                table,
                column_condition: node.column_condition,
                changes: vec![column_change(change)?],
            }),
            Alter::Comment(_) | Alter::RemoveComment => {
                let key = Arc::from("comment");
                let change = if let Alter::Comment(value) = &node.action {
                    ConnectorPropertyChange::Set {
                        key,
                        value: value.as_str().into(),
                    }
                } else {
                    ConnectorPropertyChange::Unset {
                        key,
                        if_exists: true,
                    }
                };
                Ok(Op::AlterProperties {
                    table,
                    changes: vec![change],
                    authority: ConnectorPropertyAuthority::UserStatement,
                    expected_committed_partitioning: None,
                })
            }
            Alter::Reference(_) => Err(unsupported("Cannot alter a table reference directly")),
        },
        _ => Err(unsupported("Unsupported direct table operation")),
    }
}

fn single(path: &[String]) -> Result<Arc<str>, CommandError> {
    let [name] = path else {
        return Err(unsupported(
            "Nested columns cannot be altered in this catalog",
        ));
    };
    Ok(novarocks_catalog_types::naming::normalize_identifier(name)?.into())
}

fn column_change(change: &Change) -> Result<ConnectorSchemaChange, CommandError> {
    Ok(match change {
        Change::AddColumn {
            path,
            data_type,
            nullable,
            default: None,
            position,
        } => ConnectorSchemaChange::AddColumn {
            parent: ConnectorColumnPath { segments: vec![] },
            column: ConnectorColumnDefinition {
                name: single(path)?,
                comment: None,
                data_type: crate::statement::connector_data_type(data_type)?,
                nullable: nullable.unwrap_or(true),
                default: None,
            },
            position: match position {
                ColumnPositionSql::Default => ConnectorColumnPosition::Default,
                ColumnPositionSql::First => ConnectorColumnPosition::First,
                ColumnPositionSql::After(path) => ConnectorColumnPosition::After {
                    column: single(path)?,
                },
                ColumnPositionSql::Before(path) => ConnectorColumnPosition::Before {
                    column: single(path)?,
                },
            },
        },
        Change::DropColumn { path } => ConnectorSchemaChange::DropColumn {
            path: ConnectorColumnPath {
                segments: vec![single(path)?],
            },
        },
        Change::RenameColumn { from, to } => ConnectorSchemaChange::RenameColumn {
            path: ConnectorColumnPath {
                segments: vec![single(from)?],
            },
            to: single(to)?,
        },
        _ => {
            return Err(unsupported(
                "This catalog only supports adding, dropping, or renaming a column",
            ));
        }
    })
}
