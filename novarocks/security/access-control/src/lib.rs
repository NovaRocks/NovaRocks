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

//! Authorization at the point of use. An implementation may wait for a decision
//! after it has received the complete input, including a whole discovery batch.

use async_trait::async_trait;
pub use novarocks_connector_types::{CatalogHandle, ConnectorIdentity as AccessSubject};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub type Names = BTreeSet<String>;
pub type Tables = BTreeSet<TableName>;
pub type Columns = BTreeMap<TableName, Names>;
/// SQL is analyzed in the protected relation's namespace at the point of use.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PolicyExpression {
    pub sql: String,
    pub environment_user: Option<String>,
}

pub type ColumnMasks = BTreeMap<String, PolicyExpression>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ColumnMaskError {
    Access(AccessError),
    Duplicate { column: String },
}

impl From<AccessError> for ColumnMaskError {
    fn from(error: AccessError) -> Self {
        Self::Access(error)
    }
}

pub type AccessResult<T = ()> = Result<T, AccessError>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AccessError {
    Denied(String),
    SourceUnavailable(String),
    NotSupported(String),
}

impl std::fmt::Display for AccessError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Denied(reason) => write!(f, "Access Denied: {reason}"),
            Self::SourceUnavailable(reason) | Self::NotSupported(reason) => f.write_str(reason),
        }
    }
}
impl std::error::Error for AccessError {}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct TableName {
    pub schema: String,
    pub table: String,
    connector_column_source: Option<Box<str>>,
}
impl TableName {
    pub fn new(schema: impl Into<String>, table: impl Into<String>) -> Self {
        Self {
            schema: schema.into(),
            table: table.into(),
            connector_column_source: None,
        }
    }

    /// A connector has bound a metadata relation with column permissions
    /// inherited from another table in the same schema. A spelling alone
    /// must never select that table. All other checks keep the actual name.
    pub fn metadata_relation(schema: &str, table: String, source: &str) -> Self {
        Self {
            schema: schema.into(),
            table,
            connector_column_source: Some(source.into()),
        }
    }

    /// Carry a connector-confirmed source to column checks only. The name
    /// used by system policy and row policies is always the actual relation.
    pub fn for_column_access(schema: &str, table: &str, source: Option<&str>) -> Self {
        match source {
            Some(base) => Self::metadata_relation(schema, table.to_owned(), base),
            None => Self::new(schema, table),
        }
    }

    pub fn inherits_column_permissions(&self) -> bool {
        self.connector_column_source.is_some()
    }

    pub fn connector_column_source(&self) -> Option<Self> {
        self.connector_column_source
            .as_deref()
            .map(|base| Self::new(&self.schema, base))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SystemAction {
    SetUser { principal: String, user: String },
    Impersonate(String),
    ExecuteQuery(String),
    ViewQueryOwnedBy(String),
    KillQueryOwnedBy(String),
    ReadSystemInformation,
    WriteSystemInformation,
    SetSystemSessionProperty(String),
    AccessCatalog(String),
    CreateCatalog(String),
    DropCatalog(String),
}

/// Each variant carries the inputs of a single operation. Branch names are
/// independent of the table name, as are procedure and function names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogAction {
    SetCatalogSessionProperty(String),
    ShowSchemas,
    ShowTables(String),
    ShowColumns(TableName),
    ShowCreateSchema(String),
    ShowCreateTable(TableName),
    CreateSchema(String),
    DropSchema(String),
    RenameSchema {
        from: String,
        to: String,
    },
    CreateTable(TableName),
    DropTable(TableName),
    RenameTable {
        from: TableName,
        to: TableName,
    },
    SetTableProperties(TableName),
    SetTableComment(TableName),
    SetColumnComment(TableName),
    AddColumn(TableName),
    AlterColumn(TableName),
    DropColumn(TableName),
    RenameColumn(TableName),
    SelectFromColumns {
        table: TableName,
        branch: Option<String>,
        columns: Names,
    },
    CreateViewWithSelectFromColumns {
        table: TableName,
        branch: Option<String>,
        columns: Names,
    },
    InsertIntoTable {
        table: TableName,
        branch: Option<String>,
    },
    DeleteFromTable {
        table: TableName,
        branch: Option<String>,
    },
    UpdateTableColumns {
        table: TableName,
        branch: Option<String>,
        columns: Names,
    },
    TruncateTable(TableName),
    CreateView(TableName),
    DropView(TableName),
    RenameView {
        from: TableName,
        to: TableName,
    },
    SetViewComment(TableName),
    SetViewAuthorization {
        view: TableName,
        user: String,
    },
    CreateMaterializedView(TableName),
    DropMaterializedView(TableName),
    RenameMaterializedView {
        from: TableName,
        to: TableName,
    },
    SetMaterializedViewProperties(TableName),
    SetMaterializedViewAuthorization {
        view: TableName,
        user: String,
    },
    RefreshMaterializedView(TableName),
    ExecuteProcedure {
        schema: String,
        procedure: String,
    },
    ExecuteTableProcedure {
        table: TableName,
        procedure: String,
    },
    ExecuteFunction {
        schema: String,
        function: String,
    },
    CreateViewWithExecuteFunction {
        schema: String,
        function: String,
    },
    ShowBranches(TableName),
    CreateBranch {
        table: TableName,
        branch: String,
    },
    DropBranch {
        table: TableName,
        branch: String,
    },
    FastForwardBranch {
        table: TableName,
        from: String,
        to: String,
    },
}

/// Role-local group data shared by authentication and view authorization.
#[async_trait]
pub trait UserGroups: Send + Sync {
    async fn subject(&self, user: &str) -> AccessResult<AccessSubject>;
}

pub struct NoUserGroups;
#[async_trait]
impl UserGroups for NoUserGroups {
    async fn subject(&self, user: &str) -> AccessResult<AccessSubject> {
        AccessSubject::new(user, Vec::new()).map_err(|reason| AccessError::Denied(reason.into()))
    }
}

#[async_trait]
pub trait ConnectorAccessControl: Send + Sync {
    /// False only for implementations that can never return a row filter or
    /// a mask. Empty or refreshable policies still require a normal lookup.
    fn may_supply_policies(&self, _catalog: &str) -> AccessResult<bool> {
        Ok(true)
    }

    /// Independent lookups, like check_catalog. The caller retains the expressions
    /// selected for this occurrence, not an implementation-specific policy version.
    async fn get_row_filters(
        &self,
        _subject: &AccessSubject,
        _catalog: &str,
        _table: &TableName,
    ) -> AccessResult<Vec<PolicyExpression>> {
        Ok(Vec::new())
    }

    async fn get_column_masks(
        &self,
        _subject: &AccessSubject,
        _catalog: &str,
        _table: &TableName,
        _columns: &Names,
    ) -> Result<ColumnMasks, ColumnMaskError> {
        Ok(ColumnMasks::new())
    }

    async fn check_catalog(
        &self,
        subject: &AccessSubject,
        catalog: &str,
        action: &CatalogAction,
    ) -> AccessResult;
    async fn filter_schemas(
        &self,
        subject: &AccessSubject,
        catalog: &str,
        schemas: Names,
    ) -> AccessResult<Names>;
    async fn filter_tables(
        &self,
        subject: &AccessSubject,
        catalog: &str,
        tables: Tables,
    ) -> AccessResult<Tables>;
    async fn filter_columns(
        &self,
        subject: &AccessSubject,
        catalog: &str,
        columns: Columns,
    ) -> AccessResult<Columns>;
}

#[async_trait]
pub trait SystemAccessControl: ConnectorAccessControl {
    async fn check_system(&self, subject: &AccessSubject, action: &SystemAction) -> AccessResult;
    async fn filter_catalogs(
        &self,
        subject: &AccessSubject,
        catalogs: Names,
    ) -> AccessResult<Names>;
    async fn filter_view_query_owned_by(
        &self,
        subject: &AccessSubject,
        owners: Names,
    ) -> AccessResult<Names>;
}

/// Kept only by live statement work. History and tasks retain identity alone.
#[derive(Clone)]
pub struct StatementAccess {
    pub subject: AccessSubject,
    pub policy: Arc<dyn SystemAccessControl>,
}

impl StatementAccess {
    /// Keep the authenticated subject paired with its policy for every batch.
    pub async fn filter_catalogs(&self, catalogs: Names) -> AccessResult<Names> {
        self.policy.filter_catalogs(&self.subject, catalogs).await
    }

    pub async fn filter_schemas(&self, catalog: &str, schemas: Names) -> AccessResult<Names> {
        self.policy
            .filter_schemas(&self.subject, catalog, schemas)
            .await
    }

    pub async fn filter_tables(&self, catalog: &str, tables: Tables) -> AccessResult<Tables> {
        self.policy
            .filter_tables(&self.subject, catalog, tables)
            .await
    }

    pub async fn filter_columns(&self, catalog: &str, columns: Columns) -> AccessResult<Columns> {
        self.policy
            .filter_columns(&self.subject, catalog, columns)
            .await
    }

    pub async fn check_select_from_columns(
        &self,
        catalog: &str,
        table: TableName,
        branch: Option<String>,
        columns: Names,
    ) -> AccessResult {
        self.check_catalog(
            catalog,
            CatalogAction::SelectFromColumns {
                table,
                branch,
                columns,
            },
        )
        .await
    }

    pub async fn check_system(&self, action: SystemAction) -> AccessResult {
        self.policy.check_system(&self.subject, &action).await
    }
    pub async fn check_catalog(&self, catalog: &str, action: CatalogAction) -> AccessResult {
        self.policy
            .check_catalog(&self.subject, catalog, &action)
            .await
    }
}

impl std::fmt::Debug for StatementAccess {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatementAccess")
            .field("subject", &self.subject)
            .finish_non_exhaustive()
    }
}
