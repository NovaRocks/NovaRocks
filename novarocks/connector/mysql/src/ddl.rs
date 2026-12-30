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

//! Generation-owned object mutations. Every operation sends at most one DDL
//! command and refreshes this generation even when its reply is lost.
mod sql;
#[cfg(test)]
mod tests;
use crate::{
    Dialect, Failure, MySql, Value,
    metadata::{Catalog, Lookup, remote},
};
use futures::future::BoxFuture;
use novarocks_connector_api::connector::{
    ConnectorCatalogMutation, ConnectorCatalogMutationOperation as Op,
    ConnectorCatalogMutationReceipt as Receipt, ConnectorCatalogMutationReceiving,
    ConnectorCatalogMutationReconcileRequest, ConnectorCatalogMutationRequest as Request,
    ConnectorMutationFailure as Rejection, ConnectorMutationFailureKind as Reason,
    ConnectorRequestContext, ExternalMutationEffect as Effect,
    ExternalMutationEvidence as Evidence, ExternalMutationFinalization::Complete,
    ExternalMutationOutcome,
};
use novarocks_connector_types::{
    CatalogConnectorBinding, ConnectorError as Error, ConnectorErrorKind as Kind,
    ConnectorPropertyAuthority, ConnectorPropertyChange, ConnectorTableIdentity, CreatePolicy,
    DdlPropertyDeclaration, DdlPropertyType, DdlPropertyValue, DropPolicy,
    LocalConnectorBindingEpoch,
};
pub(crate) use sql::create_table_sql;
use sql::{comment_literal, qualified};
use std::sync::Arc;

type Outcome = ExternalMutationOutcome<Receipt>;

fn invalid(message: &str) -> Error {
    Error::new(Kind::InvalidRequest, message)
}
fn unsupported(message: &str) -> Error {
    Error::new(Kind::Unsupported, message)
}
fn rejected(failure: Rejection) -> Outcome {
    Outcome::KnownUncommitted {
        failure,
        cleanup: Complete,
    }
}
fn uncertain(failure: Rejection, evidence: Evidence) -> Outcome {
    Outcome::CommitUnknown { failure, evidence }
}

pub(crate) struct Mutation {
    descriptor: CatalogConnectorBinding,
    catalog: Arc<Catalog>,
}
impl Mutation {
    pub(crate) fn new(descriptor: CatalogConnectorBinding, catalog: Arc<Catalog>) -> Self {
        Self {
            descriptor,
            catalog,
        }
    }
}

fn owned(operation: &Op, descriptor: &CatalogConnectorBinding) -> Result<(), Error> {
    let catalog = match operation {
        Op::CreateNamespace {
            namespace,
            properties,
            ..
        } if properties.is_empty() => &namespace.catalog_name,
        Op::DropNamespace { namespace, .. } => &namespace.catalog_name,
        Op::RenameTable { table, target, .. } if target.catalog_name == table.catalog_name => {
            &table.catalog_name
        }
        Op::CreateTable { table, .. }
        | Op::DropTable {
            table,
            managed: None,
            ..
        }
        | Op::AlterSchema { table, .. }
        | Op::AlterProperties {
            table,
            authority: ConnectorPropertyAuthority::UserStatement,
            expected_committed_partitioning: None,
            ..
        } => &table.catalog_name,
        _ => return Err(unsupported("Unsupported MySQL catalog operation")),
    };
    if catalog != &descriptor.catalog_name {
        return Err(invalid("MySQL DDL target belongs to another catalog"));
    }
    Ok(())
}

async fn table_name(lookup: &Lookup<'_>, table: &ConnectorTableIdentity) -> Result<String, Error> {
    let (schema, name) = lookup.object(&table.namespace, &table.table).await?;
    Ok(qualified(&schema, &name))
}

async fn prepare_sql(lookup: &Lookup<'_>, op: &Op) -> Result<Option<String>, Rejection> {
    async fn prepare(lookup: &Lookup<'_>, op: &Op) -> Result<String, Error> {
        match op {
            Op::CreateNamespace { namespace, .. } => {
                let schema = lookup.destination(None, &namespace.namespace).await?;
                Ok(format!("CREATE DATABASE {}", MySql::quote(&schema)))
            }
            Op::CreateTable {
                table,
                columns,
                properties,
                comment,
                ..
            } => {
                let schema = lookup.resolve(None, &table.namespace).await?;
                let name = lookup.destination(Some(&schema), &table.table).await?;
                create_table_sql(&schema, &name, columns, properties, comment.as_deref())
            }
            Op::DropTable { table, .. } => {
                Ok(format!("DROP TABLE {}", table_name(lookup, table).await?))
            }
            Op::AlterSchema {
                table,
                changes,
                column_condition: novarocks_connector_types::ColumnCondition::Unconditional,
            } => sql::alter_sql(&table_name(lookup, table).await?, changes),
            Op::AlterProperties { table, changes, .. } => {
                let comment = match changes.as_slice() {
                    [ConnectorPropertyChange::Set { key, value }] if key.as_ref() == "comment" => {
                        value.as_ref()
                    }
                    [ConnectorPropertyChange::Unset { key, .. }] if key.as_ref() == "comment" => "",
                    _ => return Err(unsupported("Unsupported MySQL table property change")),
                };
                Ok(format!(
                    "ALTER TABLE {} COMMENT = {}",
                    table_name(lookup, table).await?,
                    comment_literal(comment)
                ))
            }
            _ => Err(unsupported("Unsupported MySQL DDL")),
        }
    }
    if let Op::RenameTable {
        table,
        target,
        if_exists,
    } = op
    {
        let from = match table_name(lookup, table).await {
            Ok(name) => name,
            Err(e) if *if_exists && e.kind() == Kind::NotFound => return Ok(None),
            Err(e) => return Err(Rejection::from_connector(e)),
        };
        let schema = lookup
            .resolve(None, &target.namespace)
            .await
            .map_err(Rejection::from_connector)?;
        let name = lookup
            .destination(Some(&schema), &target.table)
            .await
            .map_err(Rejection::from_connector)?;
        return Ok(Some(format!(
            "RENAME TABLE {from} TO {}",
            qualified(&schema, &name)
        )));
    }
    let Op::DropNamespace {
        namespace, cascade, ..
    } = op
    else {
        return prepare(lookup, op)
            .await
            .map(Some)
            .map_err(Rejection::from_connector);
    };
    let name = lookup
        .resolve(None, &namespace.namespace)
        .await
        .map_err(Rejection::from_connector)?;
    if !cascade {
        // A stale or negative name cache cannot authorize a destructive DROP.
        let mut non_empty = false;
        lookup.query("SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA=CAST(? AS BINARY) LIMIT 1",
            vec![Value::from(name.as_str())], |_| {non_empty=true; Ok(())}).await.map_err(Rejection::from_connector)?;
        if non_empty {
            return Err(Rejection::new(
                Reason::NamespaceNotEmpty,
                format!("Cannot drop non-empty schema '{}'", namespace.namespace),
            ));
        }
    }
    Ok(Some(format!("DROP DATABASE {}", MySql::quote(&name))))
}

fn no_op(op: &Op, code: u16) -> bool {
    matches!(
        (op, code),
        (
            Op::CreateNamespace {
                policy: CreatePolicy::NoOpIfExists,
                ..
            },
            1007
        ) | (
            Op::CreateTable {
                policy: CreatePolicy::NoOpIfExists,
                ..
            },
            1050
        ) | (
            Op::DropNamespace {
                policy: DropPolicy::NoOpIfMissing,
                ..
            },
            1008
        ) | (
            Op::DropTable {
                policy: DropPolicy::NoOpIfMissing,
                ..
            },
            1049 | 1051 | 1146
        ) | (
            Op::RenameTable {
                if_exists: true,
                ..
            },
            1146
        )
    )
}
fn committed(effect: Effect, receipt: Receipt) -> Outcome {
    Outcome::KnownCommitted {
        effect,
        receipt,
        finalization: Complete,
        cleanup: Complete,
    }
}

struct Invalidate<'a>(&'a Catalog, &'a ConnectorRequestContext);
impl Drop for Invalidate<'_> {
    fn drop(&mut self) {
        self.0.invalidate(self.1);
    }
}

impl Mutation {
    async fn execute_ddl(&self, r: Request) -> Result<Outcome, Error> {
        self.admit(&r)?;
        let receipt = Receipt::try_new(
            self.descriptor.clone(),
            self.incarnation(),
            r.operation_id,
            r.operation.kind(),
            None,
        )?;
        let lookup = self.catalog.operation(&r.context).await?;
        let sql = match prepare_sql(&lookup, &r.operation).await {
            Ok(Some(sql)) => sql,
            Ok(None) => return Ok(committed(Effect::NoOp, receipt)),
            Err(e)
                if e.kind() == Reason::NotFound
                    && matches!(
                        &r.operation,
                        Op::DropNamespace {
                            policy: DropPolicy::NoOpIfMissing,
                            ..
                        } | Op::DropTable {
                            policy: DropPolicy::NoOpIfMissing,
                            ..
                        }
                    ) =>
            {
                return Ok(committed(Effect::NoOp, receipt));
            }
            Err(e) => return Ok(rejected(e)),
        };
        let _invalidate = Invalidate(&self.catalog, &r.context);
        match crate::write::execute_ddl(&self.catalog, &r.context, &sql).await {
            Ok(_) => Ok(committed(Effect::Applied, receipt)),
            Err(error @ (Failure::OutcomeUnknown | Failure::UnexpectedCommandResult)) => {
                let evidence = Evidence::try_new(
                    1,
                    self.descriptor.clone(),
                    self.incarnation(),
                    r.operation_id,
                    r.operation.kind(),
                    Default::default(),
                )?;
                Ok(uncertain(
                    Rejection::from_connector(remote(error)),
                    evidence,
                ))
            }
            Err(error) => match error {
                Failure::Rejected { code, .. } if no_op(&r.operation, code) => {
                    Ok(committed(Effect::NoOp, receipt))
                }
                Failure::Rejected {
                    code: 1007 | 1050, ..
                } => Ok(rejected(Rejection::new(
                    Reason::AlreadyExists,
                    "MySQL object already exists",
                ))),
                Failure::Rejected {
                    code: 1008 | 1051, ..
                } => Ok(rejected(Rejection::new(
                    Reason::NotFound,
                    "MySQL object does not exist",
                ))),
                other => Ok(rejected(Rejection::from_connector(remote(other)))),
            },
        }
    }
}

impl ConnectorCatalogMutation for Mutation {
    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }
    fn incarnation(&self) -> LocalConnectorBindingEpoch {
        self.catalog.key.incarnation
    }
    fn direct_ddl(&self) -> bool {
        true
    }
    fn initial_dependencies(&self) -> Result<Vec<novarocks_resource_api::SharedDependency>, Error> {
        Ok(vec![novarocks_resource_api::SharedDependency::LocalHost])
    }
    fn table_property_declarations(&self) -> Result<Vec<DdlPropertyDeclaration>, Error> {
        Ok(vec![
            DdlPropertyDeclaration::new(
                "primary_key",
                DdlPropertyType::ArrayVarchar,
                DdlPropertyValue::ArrayVarchar(vec![]),
                false,
            )
            .map_err(|_| Error::new(Kind::Internal, "Invalid MySQL primary key declaration"))?,
        ])
    }
    fn schema_property_declarations(&self) -> Result<Vec<DdlPropertyDeclaration>, Error> {
        Ok(vec![])
    }
    fn check_table_property_name(&self, _: &str) -> Result<(), Error> {
        Ok(())
    }
    fn admit(&self, r: &Request) -> Result<(), Error> {
        owned(&r.operation, &self.descriptor)
    }
    fn execute(&self, _: Request) -> Result<Outcome, Error> {
        Err(unsupported("MySQL DDL requires asynchronous execution"))
    }
    fn execute_async<'a>(
        &'a self,
        r: Request,
        _: &'a ConnectorCatalogMutationReceiving,
    ) -> BoxFuture<'a, Result<Outcome, Error>> {
        Box::pin(async move {
            Ok(self
                .execute_ddl(r)
                .await
                .unwrap_or_else(|e| rejected(Rejection::from_connector(e))))
        })
    }
    fn reconcile(&self, r: ConnectorCatalogMutationReconcileRequest) -> Result<Outcome, Error> {
        // A later name lookup cannot identify the author of an object.
        Ok(uncertain(
            Rejection::new(Reason::Unavailable, "MySQL DDL outcome is unknown"),
            r.evidence,
        ))
    }
    fn reconcile_async<'a>(
        &'a self,
        r: ConnectorCatalogMutationReconcileRequest,
        _: &'a ConnectorCatalogMutationReceiving,
    ) -> BoxFuture<'a, Result<Outcome, Error>> {
        Box::pin(async move { self.reconcile(r) })
    }
}
