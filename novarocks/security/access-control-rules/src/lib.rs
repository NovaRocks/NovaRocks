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

//! Local authorization policies and composition.

use async_trait::async_trait;
use novarocks_access_control::*;

pub struct AllowAll;
pub struct DefaultSystemAccessControl;

macro_rules! unrestricted_catalog {
    ($policy:ty) => {
        #[async_trait]
        impl ConnectorAccessControl for $policy {
            fn may_supply_policies(&self, _catalog: &str) -> AccessResult<bool> {
                Ok(false)
            }

            async fn check_catalog(
                &self,
                _: &AccessSubject,
                _: &str,
                _: &CatalogAction,
            ) -> AccessResult {
                Ok(())
            }
            async fn filter_schemas(
                &self,
                _: &AccessSubject,
                _: &str,
                schemas: Names,
            ) -> AccessResult<Names> {
                Ok(schemas)
            }
            async fn filter_tables(
                &self,
                _: &AccessSubject,
                _: &str,
                tables: Tables,
            ) -> AccessResult<Tables> {
                Ok(tables)
            }
            async fn filter_columns(
                &self,
                _: &AccessSubject,
                _: &str,
                columns: Columns,
            ) -> AccessResult<Columns> {
                Ok(columns)
            }
        }
    };
}

unrestricted_catalog!(AllowAll);
unrestricted_catalog!(DefaultSystemAccessControl);

#[async_trait]
impl SystemAccessControl for AllowAll {
    async fn check_system(&self, _: &AccessSubject, _: &SystemAction) -> AccessResult {
        Ok(())
    }
    async fn filter_catalogs(&self, _: &AccessSubject, catalogs: Names) -> AccessResult<Names> {
        Ok(catalogs)
    }
    async fn filter_view_query_owned_by(
        &self,
        _: &AccessSubject,
        owners: Names,
    ) -> AccessResult<Names> {
        Ok(owners)
    }
}

#[async_trait]
impl SystemAccessControl for DefaultSystemAccessControl {
    async fn check_system(&self, subject: &AccessSubject, action: &SystemAction) -> AccessResult {
        match action {
            SystemAction::Impersonate(user) => Err(AccessError::Denied(format!(
                "User {} cannot impersonate user {user}",
                subject.user()
            ))),
            SystemAction::WriteSystemInformation => Err(AccessError::Denied(
                "Cannot write system information".into(),
            )),
            _ => Ok(()),
        }
    }
    async fn filter_catalogs(&self, _: &AccessSubject, catalogs: Names) -> AccessResult<Names> {
        Ok(catalogs)
    }
    async fn filter_view_query_owned_by(
        &self,
        _: &AccessSubject,
        owners: Names,
    ) -> AccessResult<Names> {
        Ok(owners)
    }
}

mod manager;
mod parse;
mod patterns;
mod refresh;
mod rules;

pub use manager::AccessControlManager;
pub use refresh::{
    ConnectorPolicy, FileConfig, FileConfigError, RuleReader, RuleSource, SystemPolicy,
};

fn permit_system(allowed: bool, action: &SystemAction) -> AccessResult {
    use SystemAction::*;
    if allowed {
        return Ok(());
    }
    let message = match action {
        SetUser { user, .. } => format!("Cannot become user {user}"),
        Impersonate(user) => format!("Cannot impersonate user {user}"),
        ExecuteQuery(_) => "Cannot execute query".into(),
        ViewQueryOwnedBy(_) => "Cannot view query".into(),
        KillQueryOwnedBy(_) => "Cannot kill query".into(),
        ReadSystemInformation => "Cannot read system information".into(),
        WriteSystemInformation => "Cannot write system information".into(),
        SetSystemSessionProperty(property) => {
            format!("Cannot set system session property {property}")
        }
        AccessCatalog(catalog) => format!("Cannot access catalog {catalog}"),
        CreateCatalog(catalog) => format!("Cannot create catalog {catalog}"),
        DropCatalog(catalog) => format!("Cannot drop catalog {catalog}"),
    };
    Err(AccessError::Denied(message))
}

fn permit_catalog(
    allowed: bool,
    subject: &AccessSubject,
    catalog: &str,
    action: &CatalogAction,
) -> AccessResult {
    use CatalogAction::*;
    if allowed {
        return Ok(());
    }
    let name = |table: &TableName| format!("{catalog}.{}.{}", table.schema, table.table);
    let target = |table: &TableName, branch: Option<&str>| match branch {
        Some(branch) => format!("branch {branch} in table {}", name(table)),
        None => format!("table {}", name(table)),
    };
    let message = match action {
        SetCatalogSessionProperty(property) => {
            format!("Cannot set catalog session property {catalog}.{property}")
        }
        ShowSchemas => format!("Cannot show schemas in catalog {catalog}"),
        ShowTables(schema) => format!("Cannot show tables of schema {catalog}.{schema}"),
        ShowColumns(table) => format!("Cannot show columns of table {}", name(table)),
        ShowCreateSchema(schema) => format!("Cannot show create schema for {catalog}.{schema}"),
        ShowCreateTable(table) => format!("Cannot show create table for {}", name(table)),
        CreateSchema(schema) => format!("Cannot create schema {catalog}.{schema}"),
        DropSchema(schema) => format!("Cannot drop schema {catalog}.{schema}"),
        RenameSchema { from, to } => {
            format!("Cannot rename schema from {catalog}.{from} to {catalog}.{to}")
        }
        CreateTable(table) => format!("Cannot create table {}", name(table)),
        DropTable(table) => format!("Cannot drop table {}", name(table)),
        RenameTable { from, to } => {
            format!("Cannot rename table from {} to {}", name(from), name(to))
        }
        SetTableProperties(table) => format!("Cannot set properties of table {}", name(table)),
        SetTableComment(table) => format!("Cannot comment on table {}", name(table)),
        SetColumnComment(table) => format!("Cannot comment on a column of table {}", name(table)),
        AddColumn(table) => format!("Cannot add a column to table {}", name(table)),
        AlterColumn(table) => format!("Cannot alter a column of table {}", name(table)),
        DropColumn(table) => format!("Cannot drop a column from table {}", name(table)),
        RenameColumn(table) => format!("Cannot rename a column in table {}", name(table)),
        SelectFromColumns { table, branch, .. } => {
            format!("Cannot select from {}", target(table, branch.as_deref()))
        }
        CreateViewWithSelectFromColumns { table, branch, .. } => format!(
            "View owner '{}' cannot create view that selects from {}",
            subject.user(),
            match branch {
                Some(branch) => target(table, Some(branch)),
                None => name(table),
            }
        ),
        InsertIntoTable { table, branch } => {
            format!("Cannot insert into {}", target(table, branch.as_deref()))
        }
        DeleteFromTable { table, branch } => {
            format!("Cannot delete from {}", target(table, branch.as_deref()))
        }
        UpdateTableColumns { table, branch, .. } => format!(
            "Cannot update columns in {}",
            target(table, branch.as_deref())
        ),
        TruncateTable(table) => format!("Cannot truncate table {}", name(table)),
        CreateView(view) => format!("Cannot create view {}", name(view)),
        DropView(view) => format!("Cannot drop view {}", name(view)),
        RenameView { from, to } => {
            format!("Cannot rename view from {} to {}", name(from), name(to))
        }
        SetViewComment(view) => format!("Cannot comment on view {}", name(view)),
        SetViewAuthorization { view, user } => {
            format!("Cannot set authorization for view {} to {user}", name(view))
        }
        CreateMaterializedView(view) => format!("Cannot create materialized view {}", name(view)),
        DropMaterializedView(view) => format!("Cannot drop materialized view {}", name(view)),
        RenameMaterializedView { from, to } => format!(
            "Cannot rename materialized view from {} to {}",
            name(from),
            name(to)
        ),
        SetMaterializedViewProperties(view) => {
            format!("Cannot set properties of materialized view {}", name(view))
        }
        SetMaterializedViewAuthorization { view, user } => format!(
            "Cannot set authorization for materialized view {} to {user}",
            name(view)
        ),
        RefreshMaterializedView(view) => format!("Cannot refresh materialized view {}", name(view)),
        ExecuteProcedure { schema, procedure } => {
            format!("Cannot execute procedure {catalog}.{schema}.{procedure}")
        }
        ExecuteTableProcedure { table, procedure } => format!(
            "Cannot execute table procedure {procedure} on {}",
            name(table)
        ),
        ExecuteFunction { schema, function } => {
            format!("Cannot execute function {catalog}.{schema}.{function}")
        }
        CreateViewWithExecuteFunction { schema, function } => {
            format!(
                "View owner '{}' cannot create view that executes function {catalog}.{schema}.{function}",
                subject.user()
            )
        }
        ShowBranches(table) => format!("Cannot show branches of table {}", name(table)),
        CreateBranch { table, branch } => {
            format!("Cannot create branch {branch} in table {}", name(table))
        }
        DropBranch { table, branch } => {
            format!("Cannot drop branch {branch} from table {}", name(table))
        }
        FastForwardBranch { table, from, to } => format!(
            "Cannot fast-forward branch {from} to {to} in table {}",
            name(table)
        ),
    };
    Err(AccessError::Denied(message))
}

struct ReadOnly {
    system: bool,
}

#[async_trait]
impl SystemAccessControl for ReadOnly {
    async fn check_system(&self, _: &AccessSubject, action: &SystemAction) -> AccessResult {
        use SystemAction::*;
        permit_system(
            matches!(
                action,
                SetUser { .. }
                    | ExecuteQuery(_)
                    | ViewQueryOwnedBy(_)
                    | SetSystemSessionProperty(_)
                    | AccessCatalog(_)
            ),
            action,
        )
    }
    async fn filter_catalogs(&self, _: &AccessSubject, catalogs: Names) -> AccessResult<Names> {
        Ok(catalogs)
    }
    async fn filter_view_query_owned_by(
        &self,
        _: &AccessSubject,
        owners: Names,
    ) -> AccessResult<Names> {
        Ok(owners)
    }
}

#[async_trait]
impl ConnectorAccessControl for ReadOnly {
    fn may_supply_policies(&self, _catalog: &str) -> AccessResult<bool> {
        Ok(false)
    }

    async fn check_catalog(
        &self,
        subject: &AccessSubject,
        catalog: &str,
        action: &CatalogAction,
    ) -> AccessResult {
        use CatalogAction::*;
        let allowed = match action {
            ShowSchemas
            | ShowTables(_)
            | ShowColumns(_)
            | SetCatalogSessionProperty(_)
            | SelectFromColumns { .. }
            | CreateViewWithSelectFromColumns { .. } => true,
            ShowCreateSchema(_) | ShowCreateTable(_) | ShowBranches(_) => !self.system,
            ExecuteFunction { schema, .. } | CreateViewWithExecuteFunction { schema, .. } => {
                self.system && catalog == "system" && schema == "builtin"
            }
            _ => false,
        };
        permit_catalog(allowed, subject, catalog, action)
    }
    async fn filter_schemas(
        &self,
        _: &AccessSubject,
        _: &str,
        schemas: Names,
    ) -> AccessResult<Names> {
        Ok(schemas)
    }
    async fn filter_tables(
        &self,
        _: &AccessSubject,
        _: &str,
        tables: Tables,
    ) -> AccessResult<Tables> {
        Ok(tables)
    }
    async fn filter_columns(
        &self,
        _: &AccessSubject,
        _: &str,
        columns: Columns,
    ) -> AccessResult<Columns> {
        Ok(columns)
    }
}
