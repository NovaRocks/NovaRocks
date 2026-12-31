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

use crate::planner::table::TableDef;
use crate::planning::catalog::MetadataTableKind;
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_catalog_types::schema::CatalogTable;
use novarocks_sql_parser::ast;
use std::sync::Arc;

pub(crate) mod memory;
mod view;
pub use view::{
    SqlMvViewDependency, SqlViewColumn, SqlViewDefinition, SqlViewDialect, SqlViewOrigin,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TableLookupMode {
    SchemaOnly,
    ExplainStats,
}

#[derive(Clone, Debug)]
pub struct ResolvedAnalyzerTable {
    pub(crate) catalog: CatalogTable,
    pub(crate) planner: TableDef,
    pub(crate) derived_view: Option<Arc<SqlDerivedView>>,
}

#[derive(Clone, Debug)]
pub(crate) struct SqlDerivedView {
    pub(crate) identity: TableIdentity,
    pub(crate) binding: crate::binding::SqlTableBindingId,
    pub(crate) raw_sql: Arc<str>,
    pub(crate) columns: Arc<[SqlViewColumn]>,
}

impl ResolvedAnalyzerTable {
    pub(crate) fn from_planner(catalog: Option<&str>, database: &str, planner: TableDef) -> Self {
        let identity = TableIdentity::new(
            catalog.unwrap_or("default_catalog"),
            database,
            &planner.name,
        );
        let table = CatalogTable {
            identity,
            columns: planner.columns.clone(),
            hidden_columns: planner.iceberg_row_lineage_metadata_columns.clone(),
        };
        Self {
            catalog: table,
            planner,
            derived_view: None,
        }
    }
}

/// A captured metadata lookup for a quoted relation in a selected Iceberg catalog.
#[derive(Clone, Debug)]
pub struct QuotedMetadataTable {
    pub relation: TableIdentity,
    pub kind: MetadataTableKind,
    pub resolved: Result<ResolvedAnalyzerTable, String>,
}

/// Planner-facing table materialization extension.
///
/// This is the only ordinary analyzer/planner lookup seam: implementations
/// must return the neutral schema and planner binding from one authoritative
/// resolution.
pub trait PlannerTableProvider {
    /// Policy subqueries use the completed statement catalog, even inside
    /// the closed body of a connector-generated view.
    fn policy_catalog(&self) -> Option<&dyn PlannerTableProvider> {
        None
    }

    fn policy_bindings(&self) -> Option<&crate::compiler::PolicyBindings> {
        None
    }

    /// The coordinator resolves owner groups once per statement.
    fn view_owner(&self, _owner: &str) -> Option<&novarocks_access_control::AccessSubject> {
        None
    }

    fn resolve_table_changes(
        &self,
        invocation: &ast::TableFunctionInvocation,
        _catalog: Option<&str>,
        _stored_view: Option<&TableIdentity>,
        _subject: &crate::compiler::CheckContext,
        _catalog_subject: &crate::compiler::CheckSubject,
    ) -> Result<ResolvedAnalyzerTable, crate::analyze_error::AnalyzeError> {
        Err(crate::compiler::table_changes::function_not_found(
            &invocation.name,
        ))
    }

    fn resolve_table_for_analysis(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
    ) -> Result<ResolvedAnalyzerTable, String>;

    /// Resolve an ordinary FROM reference with its parser-owned position.
    fn resolve_table_reference_for_analysis(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        span: novarocks_sql_parser::Span,
    ) -> Result<ResolvedAnalyzerTable, crate::analyze_error::AnalyzeError> {
        self.resolve_table_for_analysis(catalog, database, table)
            .map_err(|error| crate::analyze_error::AnalyzeError::unknown_table(error, span))
    }

    /// An explicit historical request never falls back to a Current lookup.
    fn resolve_table_version_for_analysis(
        &self,
        _catalog: Option<&str>,
        _database: &str,
        _table: &str,
        version: &novarocks_sql_parser::ast::QueryPeriod,
    ) -> Result<ResolvedAnalyzerTable, crate::analyze_error::AnalyzeError> {
        Err(crate::analyze_error::AnalyzeError::unsupported_query_shape(
            "catalog does not supply historical table facts",
            version.span,
        ))
    }

    /// A fact-only stored definition, selected by the same relation lookup.
    fn resolve_view_for_analysis(
        &self,
        _catalog: Option<&str>,
        _database: &str,
        _view: &str,
    ) -> Result<Option<&SqlViewDefinition>, crate::analyze_error::AnalyzeError> {
        Ok(None)
    }

    /// Definition contexts may distinguish a virtual relation from a current
    /// statement lookup. Pure catalogs without that distinction keep the same
    /// exact fully qualified facts.
    fn resolve_definition_table_for_analysis(
        &self,
        _subject: &crate::compiler::CheckSubject,
        catalog: Option<&str>,
        database: &str,
        table: &str,
    ) -> Result<ResolvedAnalyzerTable, String> {
        self.resolve_table_for_analysis(catalog, database, table)
    }
    fn resolve_definition_table_version_for_analysis(
        &self,
        _subject: &crate::compiler::CheckSubject,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        version: &novarocks_sql_parser::ast::QueryPeriod,
    ) -> Result<ResolvedAnalyzerTable, crate::analyze_error::AnalyzeError> {
        self.resolve_table_version_for_analysis(catalog, database, table, version)
    }
    fn resolve_definition_view_for_analysis(
        &self,
        _subject: &crate::compiler::CheckSubject,
        catalog: Option<&str>,
        database: &str,
        view: &str,
    ) -> Result<Option<&SqlViewDefinition>, crate::analyze_error::AnalyzeError> {
        self.resolve_view_for_analysis(catalog, database, view)
    }
    /// Returns only the immutable declaration; never performs metadata I/O.
    fn resolve_system_table_for_analysis(
        &self,
        _catalog: Option<&str>,
        _database: &str,
        _table: &str,
        _version: Option<&novarocks_sql_parser::ast::QueryPeriod>,
    ) -> Result<
        Option<&std::sync::Arc<crate::system_table::SystemTableDeclaration>>,
        crate::analyze_error::AnalyzeError,
    > {
        Ok(None)
    }
    fn resolve_definition_system_table_for_analysis(
        &self,
        _subject: &crate::compiler::CheckSubject,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        version: Option<&novarocks_sql_parser::ast::QueryPeriod>,
    ) -> Result<
        Option<&std::sync::Arc<crate::system_table::SystemTableDeclaration>>,
        crate::analyze_error::AnalyzeError,
    > {
        self.resolve_system_table_for_analysis(catalog, database, table, version)
    }

    /// A replacement definition's target; absent relations still resolve Missing.
    fn view_definition_target(&self) -> Option<&TableIdentity> {
        None
    }

    /// Resolve a catalog scalar against an already admitted connector generation.
    fn iceberg_bucket_catalog(
        &self,
        _name: &ast::ObjectName,
        _default: Option<&str>,
    ) -> Option<String> {
        None
    }

    /// Select a captured metadata lookup using the full authored object name.
    /// A selected lookup keeps its resolution result, including a missing table.
    fn resolve_quoted_iceberg_metadata(
        &self,
        _name: &ast::ObjectName,
        _catalog: Option<&str>,
        _database: &str,
    ) -> Option<QuotedMetadataTable> {
        None
    }

    fn resolve_definition_quoted_iceberg_metadata(
        &self,
        _subject: &crate::compiler::CheckSubject,
        name: &ast::ObjectName,
        catalog: Option<&str>,
        database: &str,
    ) -> Option<QuotedMetadataTable> {
        self.resolve_quoted_iceberg_metadata(name, catalog, database)
    }

    fn iceberg_metadata_provider(&self) -> Option<&dyn IcebergMetadataTableProvider> {
        None
    }
}

pub trait IcebergMetadataTableProvider {
    fn get_iceberg_metadata_table(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        metadata_table_type: MetadataTableKind,
    ) -> Result<ResolvedAnalyzerTable, String>;

    fn get_definition_iceberg_metadata_table(
        &self,
        _subject: &crate::compiler::CheckSubject,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        metadata_table_type: MetadataTableKind,
    ) -> Result<ResolvedAnalyzerTable, String> {
        self.get_iceberg_metadata_table(catalog, database, table, metadata_table_type)
    }
}
