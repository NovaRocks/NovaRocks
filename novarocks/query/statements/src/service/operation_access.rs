// SPDX-License-Identifier: Apache-2.0

//! Dispatch authorization uses the statement's original session and target names.
//! Resolve a catalog and schema exactly as for the corresponding command.
use super::{
    CommandContextInput, ProductSqlCommand, QueryServiceError, QueryServiceErrorKind,
    TrinoStatementPreparation as Prep, ast, cancellation_error,
};
use crate::sql::materialized_view::{CROSS_CATALOG_MV_RENAME, resolve_trino_target};
use crate::sql::{lower_object_name, table_procedure::declared_table_procedure_kind};
use novarocks_access_control::{CatalogAction as Action, StatementAccess, SystemAction, TableName};
use novarocks_catalog_types::naming::{
    normalize_catalog_name, resolve_catalog_namespace_name, resolve_catalog_table_name,
};
use novarocks_sql::semantic::{
    CatalogSqlCommand as Catalog,
    command::{
        IcebergColumnSqlAction, IcebergReferenceKindSql, IcebergReferenceSqlAction,
        IcebergSchemaSqlChange, IcebergTableSqlAction,
    },
};

pub struct CommandAccess<'a> {
    pub access: &'a StatementAccess,
    pub catalog: Option<&'a str>,
    pub database: &'a str,
}

fn invalid(error: String) -> QueryServiceError {
    QueryServiceError::new(QueryServiceErrorKind::InvalidValue, error)
}

impl<'a> CommandAccess<'a> {
    pub fn new(access: &'a StatementAccess, input: &'a CommandContextInput) -> Self {
        let session = input.request.session();
        Self {
            access,
            catalog: session.current_catalog(),
            database: session.current_database(),
        }
    }
    fn target(&self, parts: &[String]) -> Result<(String, TableName), QueryServiceError> {
        let resolved =
            resolve_catalog_table_name(parts, self.catalog, self.database).map_err(invalid)?;
        Ok((
            resolved.catalog,
            TableName::new(resolved.namespace, resolved.table),
        ))
    }
    async fn table(
        &self,
        parts: &[String],
        action: impl FnOnce(TableName) -> Action,
    ) -> Result<(), QueryServiceError> {
        let (catalog, name) = self.target(parts)?;
        self.access.check_catalog(&catalog, action(name)).await?;
        Ok(())
    }
    async fn catalog_procedure(
        &self,
        parts: &[String],
        procedure: &str,
        table_action: impl FnOnce(TableName) -> Action,
    ) -> Result<(), QueryServiceError> {
        let (catalog, table) = self.target(parts)?;
        self.access
            .check_catalog(
                &catalog,
                Action::ExecuteProcedure {
                    schema: "system".into(),
                    procedure: procedure.into(),
                },
            )
            .await?;
        self.access
            .check_catalog(&catalog, table_action(table))
            .await?;
        Ok(())
    }
    async fn object(
        &self,
        name: &ast::ObjectName,
        action: impl FnOnce(TableName) -> Action,
    ) -> Result<(), QueryServiceError> {
        self.table(&lower_object_name(name).parts, action).await
    }
    async fn view(
        &self,
        name: &ast::ObjectName,
        action: impl FnOnce(TableName) -> Action,
    ) -> Result<(), QueryServiceError> {
        let session = Self {
            access: self.access,
            catalog: self
                .catalog
                .or(Some(novarocks_catalog_types::naming::DEFAULT_CATALOG)),
            database: self.database,
        };
        session.object(name, action).await
    }
    async fn materialized_view(
        &self,
        name: &ast::ObjectName,
        action: impl FnOnce(TableName) -> Action,
    ) -> Result<(), QueryServiceError> {
        let (_, target) = resolve_trino_target(name, self.catalog, self.database)?;
        self.access
            .check_catalog(
                &target.catalog,
                action(TableName::new(target.namespace, target.table)),
            )
            .await?;
        Ok(())
    }
    async fn schema(
        &self,
        parts: &[String],
        action: impl FnOnce(String) -> Action,
    ) -> Result<(), QueryServiceError> {
        let target = resolve_catalog_namespace_name(
            parts,
            self.catalog
                .or(Some(novarocks_catalog_types::naming::DEFAULT_CATALOG)),
        )
        .map_err(invalid)?;
        self.access
            .check_catalog(&target.catalog, action(target.namespace))
            .await?;
        Ok(())
    }

    pub async fn product(&self, command: &ProductSqlCommand) -> Result<(), QueryServiceError> {
        let ProductSqlCommand::Catalog(command) = command else {
            return Ok(());
        };
        match command.as_ref() {
            Catalog::DropCatalog { name, .. } => self
                .access
                .check_system(SystemAction::DropCatalog(
                    normalize_catalog_name(name).map_err(invalid)?,
                ))
                .await
                .map_err(Into::into),
            Catalog::CreateCatalog(node) => self
                .access
                .check_system(SystemAction::CreateCatalog(
                    normalize_catalog_name(&node.name).map_err(invalid)?,
                ))
                .await
                .map_err(Into::into),
            Catalog::CreateDatabase { name, .. } => {
                self.schema(&name.parts, Action::CreateSchema).await
            }
            Catalog::DropDatabase { name, .. } => {
                self.schema(&name.parts, Action::DropSchema).await
            }
            Catalog::CreateTable(node) => self.table(&node.name.parts, Action::CreateTable).await,
            Catalog::DropTable { name, .. } => self.table(&name.parts, Action::DropTable).await,
            Catalog::RenameTable { name, target, .. } => {
                let (catalog, from) = self.target(&name.parts)?;
                let (_, to) = self.target(&target.parts)?;
                self.access
                    .check_catalog(&catalog, Action::RenameTable { from, to })
                    .await?;
                Ok(())
            }
            Catalog::RegisterTable { name, .. } => {
                self.catalog_procedure(&name.parts, "register_table", Action::CreateTable)
                    .await
            }
            Catalog::UnregisterTable { name } => {
                self.catalog_procedure(&name.parts, "unregister_table", Action::DropTable)
                    .await
            }
            // Catalog commands check the existing schema or final redirected
            // table once its original metadata generation has been selected.
            Catalog::ShowCreateTable { .. } | Catalog::ShowCreateSchema { .. } => Ok(()),
            Catalog::TruncateTable { table, .. } => {
                self.table(&table.parts, Action::TruncateTable).await
            }
            Catalog::AlterIcebergTable(node) => {
                self.table(&node.table.parts, |table| {
                    use IcebergSchemaSqlChange as Change;
                    use IcebergTableSqlAction as Alter;
                    match &node.action {
                        Alter::Schema(Change::AddColumn { .. }) => Action::AddColumn(table),
                        Alter::Schema(Change::DropColumn { .. }) => Action::DropColumn(table),
                        Alter::Schema(Change::RenameColumn { .. }) => Action::RenameColumn(table),
                        Alter::Schema(Change::AlterColumn {
                            action: IcebergColumnSqlAction::Comment(_),
                            ..
                        }) => Action::SetColumnComment(table),
                        Alter::Schema(Change::ModifyColumn { .. } | Change::AlterColumn { .. }) => {
                            Action::AlterColumn(table)
                        }
                        Alter::Comment(_) | Alter::RemoveComment => Action::SetTableComment(table),
                        Alter::Reference(IcebergReferenceSqlAction::Create {
                            kind, name, ..
                        }) => match kind {
                            IcebergReferenceKindSql::Branch => Action::CreateBranch {
                                table,
                                branch: name.clone(),
                            },
                            IcebergReferenceKindSql::Tag => Action::ExecuteTableProcedure {
                                table,
                                procedure: "create_tag".into(),
                            },
                        },
                        Alter::Reference(IcebergReferenceSqlAction::Drop {
                            kind, name, ..
                        }) => match kind {
                            IcebergReferenceKindSql::Branch => Action::DropBranch {
                                table,
                                branch: name.clone(),
                            },
                            IcebergReferenceKindSql::Tag => Action::ExecuteTableProcedure {
                                table,
                                procedure: "drop_tag".into(),
                            },
                        },
                    }
                })
                .await
            }
        }
    }

    pub async fn preparation(&self, source: &str, command: &Prep) -> Result<(), QueryServiceError> {
        let branch = |table: &ast::Table| table.branch.as_ref().map(|value| value.value.clone());
        match command {
            Prep::CreateCatalog(node) => self
                .access
                .check_system(SystemAction::CreateCatalog(
                    normalize_catalog_name(&node.catalog_name.value).map_err(invalid)?,
                ))
                .await
                .map_err(Into::into),
            Prep::CreateSchema(node) => {
                self.schema(
                    &lower_object_name(&node.schema_name).parts,
                    Action::CreateSchema,
                )
                .await
            }
            Prep::SetTableProperties { name, .. } => {
                self.object(name, Action::SetTableProperties).await
            }
            Prep::CreateTableAsSelect(node) => self.object(&node.name, Action::CreateTable).await,
            Prep::CreateBranch(node) => {
                crate::sql::trino_table_command::validate_trino_create_branch(source, node)?;
                self.object(&node.table_name, |table| Action::CreateBranch {
                    table,
                    branch: node.branch_name.value.clone(),
                })
                .await
            }
            Prep::Insert(node) | Prep::ValidateInsert(node) | Prep::IoInsert(node) => {
                self.object(&node.table.name, |table| Action::InsertIntoTable {
                    table,
                    branch: branch(&node.table),
                })
                .await
            }
            Prep::Delete(node) | Prep::ExplainDelete(node) => {
                self.object(&node.table.name, |table| Action::DeleteFromTable {
                    table,
                    branch: branch(&node.table),
                })
                .await
            }
            Prep::Update(node) => {
                self.object(&node.table.name, |table| Action::UpdateTableColumns {
                    table,
                    branch: branch(&node.table),
                    columns: node
                        .assignments
                        .iter()
                        .map(|a| a.name.value.to_lowercase())
                        .collect(),
                })
                .await
            }
            Prep::Merge(node) => {
                let relation = match &node.target {
                    ast::Relation::Aliased(alias) => alias.relation.as_ref(),
                    other => other,
                };
                let ast::Relation::Table(target) = relation else {
                    // The shape checker rejects non-table targets.
                    return Ok(());
                };
                let (catalog, name) = self.target(&lower_object_name(&target.name).parts)?;
                for case in &node.cases {
                    let table = name.clone();
                    let branch = branch(target);
                    let action = match case {
                        ast::TrinoMergeCase::Delete { .. } => {
                            Action::DeleteFromTable { table, branch }
                        }
                        ast::TrinoMergeCase::Insert { .. } => {
                            Action::InsertIntoTable { table, branch }
                        }
                        ast::TrinoMergeCase::Update { assignments, .. } => {
                            Action::UpdateTableColumns {
                                table,
                                branch,
                                columns: assignments
                                    .iter()
                                    .map(|a| a.target.value.to_lowercase())
                                    .collect(),
                            }
                        }
                    };
                    self.access.check_catalog(&catalog, action).await?;
                }
                Ok(())
            }
            Prep::MaterializedViewExecute(node) => {
                if declared_table_procedure_kind(&node.procedure_name)
                    .is_some_and(|kind| kind.supports_materialized_view())
                {
                    let (_, target) =
                        resolve_trino_target(&node.table.name, self.catalog, self.database)?;
                    crate::sql::table_operation::check_mv_procedure(
                        self.access,
                        &target.catalog,
                        TableName::new(target.namespace, target.table),
                        node,
                    )
                    .await?;
                }
                Ok(())
            }
            Prep::RollbackCall(call) => {
                self.access
                    .check_catalog(
                        &call.catalog,
                        Action::ExecuteProcedure {
                            schema: "system".into(),
                            procedure: "rollback_to_snapshot".into(),
                        },
                    )
                    .await?;
                Ok(())
            }
            Prep::TableExecute(node) => {
                let Some(kind) = declared_table_procedure_kind(&node.procedure_name) else {
                    return Ok(());
                };
                let (catalog, table) = self.target(&lower_object_name(&node.table.name).parts)?;
                crate::sql::table_operation::check_table_procedure(
                    self.access,
                    &catalog,
                    table,
                    node,
                    kind,
                )
                .await?;
                Ok(())
            }
            Prep::Call(node) if crate::sql::materialized_view::owns_typed_call(&node.name) => {
                if let [catalog, schema, name] = node.name.parts.as_slice() {
                    self.access
                        .check_catalog(
                            &normalize_catalog_name(&catalog.value).map_err(invalid)?,
                            Action::ExecuteProcedure {
                                schema: schema.value.to_lowercase(),
                                procedure: name.value.to_lowercase(),
                            },
                        )
                        .await?;
                }
                Ok(())
            }
            // Object classification and principal validation precede authorization.
            Prep::SetViewAuthorization(_) | Prep::SetMaterializedViewAuthorization(_) => Ok(()),
            Prep::CreateView(node) => self.view(&node.name, Action::CreateView).await,
            Prep::DropView(node) => self.view(&node.name, Action::DropView).await,
            Prep::ShowCreateView(node) | Prep::ShowCreateMaterializedView(node) => {
                self.view(&node.name, Action::ShowCreateTable).await
            }
            Prep::CreateMaterializedView { statement, .. } => {
                self.materialized_view(&statement.name, Action::CreateMaterializedView)
                    .await
            }
            Prep::DropMaterializedView(node) => {
                self.materialized_view(&node.name, Action::DropMaterializedView)
                    .await
            }
            Prep::RefreshMaterializedView(node) | Prep::ExplainRefreshMaterializedView(node, _) => {
                self.materialized_view(&node.table.name, Action::RefreshMaterializedView)
                    .await
            }
            Prep::SetMaterializedViewProperties { name, .. } => {
                self.materialized_view(name, Action::SetMaterializedViewProperties)
                    .await
            }
            Prep::RenameMaterializedView(node) => {
                let (_, source) = resolve_trino_target(&node.source, self.catalog, self.database)?;
                let (_, destination) =
                    resolve_trino_target(&node.target, Some(&source.catalog), &source.namespace)?;
                if destination.catalog != source.catalog {
                    return Err(QueryServiceError::new(
                        QueryServiceErrorKind::Unsupported,
                        CROSS_CATALOG_MV_RENAME,
                    ));
                }
                self.access
                    .check_catalog(
                        &source.catalog,
                        Action::RenameMaterializedView {
                            from: TableName::new(source.namespace, source.table),
                            to: TableName::new(destination.namespace, destination.table),
                        },
                    )
                    .await?;
                Ok(())
            }
            Prep::CommentMaterializedView(node) => {
                self.materialized_view(&node.name, Action::SetViewComment)
                    .await
            }
            Prep::CommentColumn(node) => {
                let mut parts = lower_object_name(&node.name).parts;
                parts.pop();
                self.table(&parts, Action::SetColumnComment).await
            }
            // CREATE TABLE and ANALYZE require a metadata observation first.
            // The remaining forms are lowered into a product command, checked by
            // their own action, or rejected by existing capability checks.
            Prep::DropSchemaCascade(_)
            | Prep::RenameSchema(_)
            | Prep::CreateTable(_)
            | Prep::AddColumn(_)
            | Prep::RenameColumn(_)
            | Prep::DropColumn(_)
            | Prep::SetColumnType(_)
            | Prep::DropNotNullConstraint(_)
            | Prep::CommentTable(_)
            | Prep::Analyze(_)
            | Prep::DropBranch(_)
            | Prep::FastForwardBranch(_)
            | Prep::ShowBranches(_)
            | Prep::CatalogCall(_)
            | Prep::Call(_)
            | Prep::KillQuery(_) => Ok(()),
        }
    }
}

pub async fn while_active(
    input: &CommandContextInput,
    check: impl Future<Output = Result<(), QueryServiceError>>,
) -> Result<(), QueryServiceError> {
    tokio::select! {
        biased;
        reason = input.cancellation.cancelled() => Err(cancellation_error(reason)),
        result = check => result,
    }
}
