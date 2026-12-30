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

//! Query-application view contracts.
//!
//! Query application owns the SQL-facing view service and its immutable
//! vocabulary. Role adapters implement only the connector-backed metadata
//! operations required by external views.

pub mod command;
use std::collections::HashMap;

use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::DropPolicy;
use novarocks_sql::compiler::SqlCapturedCatalogPreparation;
use novarocks_sql_parser::Span;
use novarocks_sql_parser::ast::{ObjectName, Query, TrinoCreateView, TrinoDropView};

use crate::persisted_query_definition::PersistedQueryDefinition;

pub(crate) mod errors;

pub use crate::view_service::{LocalViewSnapshot, QueryViewService};

#[derive(Clone, Copy)]
pub struct ViewRequestContext<'a> {
    pub current_catalog: Option<&'a str>,
    pub current_database: &'a str,
    /// Query-owned context used by connector reads and external view mutations.
    pub connector_context: Option<&'a ConnectorRequestContext>,
}

#[derive(Clone, Debug)]
pub struct PreparedViewTransfer {
    pub target: ViewTarget,
    pub owner: String,
    pub span: Span,
    pub(crate) expected_uuid: [u8; 16],
}

#[derive(Clone, Debug)]
pub enum ViewStatementResult {
    PreparedTransfer(Box<PreparedViewTransfer>),
    /// The target and definition text are fixed; the definition still needs its
    /// catalog facts and analysis.
    PendingCreate(Box<PendingViewCreation>),
    Ok,
    Definition {
        name: String,
        ddl: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ViewTarget {
    pub catalog: String,
    pub database: String,
    pub view: String,
}

impl ViewTarget {
    pub(crate) fn qualified_name(&self) -> String {
        format!("{}.{}.{}", self.catalog, self.database, self.view)
    }
}

pub use novarocks_sql::planning::catalog::SqlViewColumn as ViewColumnDefinition;

/// A creation admitted before its definition is analyzed. Name resolution and
/// publication use the local view snapshot captured with the existence check.
#[derive(Clone, Debug)]
pub struct PendingViewCreation {
    pub(crate) execution_mode: novarocks_connector_types::ViewExecutionMode,
    pub(crate) target: ViewTarget,
    pub(crate) definition: PersistedQueryDefinition,
    pub(crate) query: Query,
    pub(crate) local_views: LocalViewSnapshot,
    pub(crate) comment: Option<String>,
    pub(crate) span: Span,
    pub(crate) or_replace: bool,
    pub(crate) if_not_exists: bool,
}

impl PendingViewCreation {
    pub fn query(&self) -> &Query {
        &self.query
    }

    pub fn default_catalog(&self) -> &str {
        &self.definition.resolution.default_catalog
    }

    pub fn default_database(&self) -> &str {
        &self.definition.resolution.default_database
    }

    pub fn local_views(&self) -> &LocalViewSnapshot {
        &self.local_views
    }

    /// Begin resolving the definition in its saved namespace. The target is
    /// bound here so a replacement that reaches itself is reported as recursive.
    pub fn capture_definition(
        &self,
        control: novarocks_sql::compiler::SqlCompileControl,
        qualifications: novarocks_sql::compiler::CatalogQualifications,
    ) -> Result<SqlCapturedCatalogPreparation, novarocks_sql::compiler::SqlCompileError> {
        SqlCapturedCatalogPreparation::try_new_definition_with_qualifications(
            self.query.clone(),
            self.default_catalog(),
            self.default_database(),
            Some(novarocks_catalog_types::naming::TableIdentity::new(
                &self.target.catalog,
                &self.target.database,
                &self.target.view,
            )),
            control,
            qualifications,
        )
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct CreateExternalViewRequest {
    pub execution_mode: novarocks_connector_types::ViewExecutionMode,
    pub target: ViewTarget,
    pub columns: Vec<ViewColumnDefinition>,
    pub definition: PersistedQueryDefinition,
    pub comment: Option<String>,
    pub or_replace: bool,
    pub if_not_exists: bool,
    pub properties: Vec<(String, String)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedExternalView {
    pub execution_mode: novarocks_connector_types::ViewExecutionMode,
    pub definition: PersistedQueryDefinition,
    pub comment: Option<String>,
    pub properties: HashMap<String, String>,
}

/// Semantic input to the existing view service.
pub enum ViewCommand<'a> {
    SetAuthorization {
        source: &'a str,
        node: &'a novarocks_sql_parser::ast::TrinoSetAuthorization,
    },
    Create(CreateViewCommand<'a>),
    Drop {
        source: &'a str,
        node: &'a TrinoDropView,
    },
    ShowCreate {
        source: &'a str,
        name: &'a ObjectName,
    },
}

pub struct CreateViewCommand<'a> {
    pub(crate) source: &'a str,
    pub(crate) execution_mode: novarocks_connector_types::ViewExecutionMode,
    pub(crate) span: Span,
    pub(crate) name: &'a ObjectName,
    pub(crate) query: &'a Query,
    pub(crate) raw_query: &'a str,
    pub(crate) comment: Option<&'a str>,
    pub(crate) or_replace: bool,
    pub(crate) if_not_exists: bool,
}

impl<'a> ViewCommand<'a> {
    pub fn trino_create(
        source: &'a str,
        node: &'a TrinoCreateView,
        user: std::sync::Arc<str>,
    ) -> Result<Self, crate::session_error::QueryServiceError> {
        use crate::session_error::{QueryServiceError, QueryServiceErrorKind};
        use crate::sql::trino_admission::unsupported_statement;
        use novarocks_connector_types::ViewExecutionMode;
        use novarocks_sql_parser::ast::ViewSecurity;
        let execution_mode = match node.security {
            None | Some(ViewSecurity::Definer) => ViewExecutionMode::Definer { owner: user },
            Some(ViewSecurity::Invoker) => ViewExecutionMode::Invoker,
        };
        if !node.properties.is_empty() {
            return Err(unsupported_statement(
                source,
                node.span,
                "CREATE VIEW WITH properties",
            ));
        }
        let raw_query = source
            .get(node.query.span.start()..node.query.span.end())
            .ok_or_else(|| {
                QueryServiceError::new(
                    QueryServiceErrorKind::Internal,
                    "View definition span does not belong to its SQL source",
                )
            })?;
        Ok(Self::Create(CreateViewCommand {
            source,
            execution_mode,
            span: node.span,
            name: &node.name,
            query: &node.query,
            raw_query,
            comment: node.comment.as_deref(),
            or_replace: node.replace,
            if_not_exists: node.not_exists,
        }))
    }
}

pub type ViewAnalysis = (
    Vec<ViewColumnDefinition>,
    Vec<novarocks_sql::compiler::AccessRecord>,
    novarocks_sql::compiler::StatementReferences,
);

/// A single definition analysis shared by permission checks and publication.
#[derive(Clone, Debug)]
pub struct PreparedViewCreation {
    pub reads: Vec<novarocks_sql::compiler::AccessRecord>,
    pub references: novarocks_sql::compiler::StatementReferences,
    pub(crate) publication: ViewPublication,
}

#[derive(Clone, Debug)]
pub(crate) enum ViewPublication {
    Session {
        target: ViewTarget,
        declaration: std::sync::Arc<novarocks_sql::planning::catalog::SqlViewDefinition>,
        comment: Option<String>,
        policy: novarocks_connector_types::CreateOrReplacePolicy,
        expected_uuid: Option<[u8; 16]>,
    },
    External {
        request: CreateExternalViewRequest,
        span: Span,
    },
}

/// Query-application-owned view command and declaration service.
pub trait ViewService: Send + Sync {
    fn catalog_snapshot(&self) -> Result<LocalViewSnapshot, String>;

    fn execute_command(
        &self,
        engine: &dyn ViewEngine,
        command: ViewCommand<'_>,
        context: ViewRequestContext<'_>,
    ) -> Result<ViewStatementResult, crate::api::CommandError>;

    /// Analyze a pending creation after every relation of its definition has
    /// been resolved. The preparation must come from the same pending creation.
    fn analyze_create(
        &self,
        engine: &dyn ViewEngine,
        pending: PendingViewCreation,
        preparation: SqlCapturedCatalogPreparation,
        statement_session: Option<&novarocks_sql::sql_mode::StatementSessionEnvironment>,
    ) -> Result<PreparedViewCreation, crate::api::CommandError>;

    fn publish_create(
        &self,
        engine: &dyn ViewEngine,
        prepared: PreparedViewCreation,
        source: &str,
        context: &ConnectorRequestContext,
    ) -> Result<(), crate::api::CommandError>;

    /// Publish only after SetViewAuthorization has succeeded for the prepared
    /// target and literal owner. The observed UUID stays bound across the check.
    fn publish_transfer(
        &self,
        engine: &dyn ViewEngine,
        prepared: PreparedViewTransfer,
        source: &str,
        context: &ConnectorRequestContext,
    ) -> Result<(), crate::api::CommandError>;

    fn drop_database(&self, catalog: &str, database: &str) -> Result<(), String>;
}

/// Creation needs only the object kind. Transfer also needs the original UUID.
#[derive(Clone, Copy, Debug)]
pub enum ViewObservation {
    CreateIfAbsent,
    Transfer,
}

#[derive(Clone, Debug)]
pub enum ViewObject {
    View { uuid: Option<[u8; 16]> },
    MaterializedView,
    Table,
}

/// Role-local external-view metadata and mutation adapter.
pub trait ViewEngine: Send + Sync {
    /// Classify without loading the SQL body. A transfer requires the UUID of
    /// the observed plain view. A conditional create also checks for a table.
    fn observe_view(
        &self,
        target: &ViewTarget,
        purpose: ViewObservation,
        context: &ConnectorRequestContext,
    ) -> Result<Option<ViewObject>, crate::api::CommandError>;
    /// Change only the owner of the same external object. The connector
    /// decides whether the view still exists and has a transferable owner.
    fn set_view_owner(
        &self,
        target: &ViewTarget,
        expected_uuid: [u8; 16],
        owner: &str,
        context: &ConnectorRequestContext,
    ) -> Result<(), crate::api::CommandError>;
    fn create_external_view(
        &self,
        request: CreateExternalViewRequest,
        context: &ConnectorRequestContext,
    ) -> Result<(), crate::api::CommandError>;
    fn drop_external_view(
        &self,
        target: &ViewTarget,
        context: &ConnectorRequestContext,
        policy: DropPolicy,
    ) -> Result<(), crate::api::CommandError>;
    fn load_external_view(
        &self,
        target: &ViewTarget,
        context: &ConnectorRequestContext,
    ) -> Result<Option<ResolvedExternalView>, crate::api::CommandError>;

    /// Analyze a definition whose catalog facts are already complete. This
    /// performs no catalog lookup.
    fn analyze_view_definition(
        &self,
        preparation: SqlCapturedCatalogPreparation,
        statement_session: Option<&novarocks_sql::sql_mode::StatementSessionEnvironment>,
    ) -> Result<ViewAnalysis, novarocks_sql::compiler::SqlCompileError>;
}

#[cfg(test)]
mod tests;
