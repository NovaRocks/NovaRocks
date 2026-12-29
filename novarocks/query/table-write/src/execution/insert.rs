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

//! Original statement-action port and shared INSERT target facts.

use std::sync::Arc;

use crate::kernel::DmlExecutionKernel;
use novarocks_catalog_types::schema::ColumnDef;
use novarocks_execution_types::query_options::QueryOptions;

/// A target name before catalog/backend resolution.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InsertTargetName {
    pub parts: Vec<String>,
}

/// Complete original INSERT input for its registered statement action.
/// Fields are not an authority constructor for downstream callers.
pub struct InsertStatementInput {
    pub command: crate::dml::insert::command::InsertCommand,
    pub reference: crate::dml::insert::InsertTargetRef,
    pub sql: Arc<str>,
    pub context: novarocks_query::admitted_query_context::RequestContext,
    pub query_options: QueryOptions,
    pub launcher: Arc<dyn novarocks_query::logical_execution::LogicalExecutionLauncher>,
    #[cfg(novarocks_dev_controls)]
    pub observation: Option<novarocks_query::preparation_diagnostics::StatementObservationHandle>,
}

/// Iceberg write port used by coordinator-owned INSERT orchestration.
// Design: ADR-0021 (docs/adr/ADR-0021-native-frontend-insert-is-iceberg-only.md)
pub struct InsertDescriptionInput {
    pub command: crate::dml::insert::command::InsertCommand,
    pub reference: crate::dml::insert::InsertTargetRef,
    pub request: novarocks_query::admitted_query_context::RequestContext,
    pub connector: novarocks_connector_api::connector::ConnectorRequestContext,
    pub control: novarocks_sql::compiler::SqlCompileControl,
    pub source: Arc<str>,
    pub target_span: novarocks_sql_parser::Span,
}

pub struct PreparedInsertDescription {
    pub target: novarocks_catalog_types::naming::TableIdentity,
    pub bindings: Arc<crate::planning::WriteBindings>,
    pub query: novarocks_sql_parser::ast::Query,
    pub assignments: novarocks_sql::compiler::SqlWriteAssignments,
}

#[async_trait::async_trait]
pub trait InsertEngine: Send + Sync {
    fn explain_kernel(&self) -> DmlExecutionKernel;
    async fn describe_insert(
        &self,
        input: InsertDescriptionInput,
    ) -> Result<PreparedInsertDescription, novarocks_query::session_error::QueryServiceError>;

    fn prepare_statement_action(
        &self,
        input: InsertStatementInput,
    ) -> Result<
        Box<dyn novarocks_query::session_control::GovernedStatementAction>,
        novarocks_catalog::resolver::TargetResolutionError,
    >;
}

#[async_trait::async_trait]
impl InsertEngine for DmlExecutionKernel {
    fn explain_kernel(&self) -> DmlExecutionKernel {
        self.clone()
    }
    async fn describe_insert(
        &self,
        input: InsertDescriptionInput,
    ) -> Result<PreparedInsertDescription, novarocks_query::session_error::QueryServiceError> {
        crate::actions::insert_action::describe(self, input).await
    }

    fn prepare_statement_action(
        &self,
        input: InsertStatementInput,
    ) -> Result<
        Box<dyn novarocks_query::session_control::GovernedStatementAction>,
        novarocks_catalog::resolver::TargetResolutionError,
    > {
        crate::actions::insert_action::prepare(self.clone(), input)
    }
}

/// Shape the INSERT target columns from one exact connector metadata load.
///
/// Every fact INSERT shaping needs is signed per column by the connector, so no
/// concrete table is opened here:
///
/// - `ConnectorTableMetadata::schema` is the full physical Arrow schema. Hidden
///   columns are *marked* in the planning facts rather than removed from the
///   schema, so this field set is the connector's whole current schema.
/// - `write_input()` carries the complete signed Field/W/T declaration where
///   writing differs from reading. Absence preserves the complete read binding,
///   including its nominal domain and all nested NULL declarations.
/// - `write_default()` is the value a write omitting the column receives; it
///   projects onto the neutral catalog vocabulary variant-for-variant.
pub fn insert_columns_from_connector_metadata(
    metadata: &novarocks_connector_api::connector::ConnectorTableMetadata,
) -> Result<Vec<ColumnDef>, String> {
    novarocks_catalog::connector::require_current_write_authority(&metadata.planning_facts)?;
    let column_facts = metadata.planning_facts.column_facts();
    metadata
        .schema()
        .fields()
        .iter()
        .enumerate()
        // The neutral schema is the read schema: it carries the Iceberg
        // metadata columns (`_file`, `_pos`, row-lineage) that a scan exposes
        // but that are not part of the table's declared column list. SQL column
        // binding must see only declared columns, so drop the ones the connector
        // marked as system columns. Hidden-but-declared columns (the IMV apply
        // key, aggregate-state columns) are `Ordinary` and stay.
        .filter(|(ordinal, _)| {
            column_facts.get(*ordinal).is_none_or(|fact| {
                fact.role() != novarocks_connector_types::ConnectorTableColumnRole::RowLineageSystem
            })
        })
        .map(|(ordinal, _)| {
            novarocks_catalog::connector::connector_write_column(
                metadata,
                ordinal,
                novarocks_catalog::connector::connector_write_default_at(
                    &metadata.planning_facts,
                    ordinal,
                ),
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn insert_engine_is_object_safe() {
        fn accepts_object_safe_engine(_engine: Option<&dyn InsertEngine>) {}
        accepts_object_safe_engine(None);
    }
}
