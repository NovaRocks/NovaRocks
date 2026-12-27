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

//! Whose privileges a definition is analyzed with, and the check of what it read.
//!
//! Every wait goes through the named I/O gate, so a CPU turn never suspends on
//! a group source or an access policy directly.

use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::{
    ConnectorCurrentView, ConnectorError, ConnectorErrorKind, ViewExecutionMode,
};
use novarocks_failure_types::connector_reason::CatalogDdlFailure;
use novarocks_sql::analyze_error::AnalyzeErrorKind;
use novarocks_sql::compiler::{AccessRecord, SqlCompileError};

use super::io_gate::{MvRefreshPreparationIo, connector_error};
use crate::domain::application::MvApplicationError;
use crate::domain::iceberg_refresh::IcebergMvCorePorts;

/// Only the refresh target must have an owner. Its value is not used for access.
pub(super) fn require_target_owner(
    public: &ConnectorCurrentView,
) -> Result<(), MvApplicationError> {
    let metadata = public
        .metadata
        .as_ref()
        .map_err(|error| connector_error(error.clone()))?;
    if matches!(metadata.execution_mode, ViewExecutionMode::Invoker) {
        return Err(not_supported(format!(
            "Materialized view '{}.{}.{}' does not have an owner; run ALTER MATERIALIZED VIEW \
             ... SET AUTHORIZATION or CREATE OR REPLACE MATERIALIZED VIEW before refreshing it",
            public.identity.catalog_name.as_str(),
            public.identity.namespace,
            public.identity.view
        )));
    }
    Ok(())
}

impl MvRefreshPreparationIo {
    pub(crate) async fn check_definition_access(
        &self,
        source: &IcebergMvCorePorts,
        records: &[AccessRecord],
        context: &ConnectorRequestContext,
    ) -> Result<(), MvApplicationError> {
        if records.is_empty() {
            return Ok(());
        }
        let access = novarocks_query::preparation::access_checks::caller_access(
            context,
            source.connector_control_host().access_control(),
        )
        .map_err(MvApplicationError::from_compile)?;
        self.check_access(records.into(), access, context.stop().clone())
            .await
            .map_err(access_failure)
    }
}

pub(crate) fn policy_analysis(
    ports: &IcebergMvCorePorts,
    catalog: &novarocks_sql::compiler::SqlCapturedCatalog,
    current_database: &str,
    query: &novarocks_sql_parser::ast::Query,
    caller: novarocks_access_control::AccessSubject,
    context: &ConnectorRequestContext,
) -> Result<novarocks_sql::compiler::SqlMvPolicyAnalysis, MvApplicationError> {
    novarocks_sql::compiler::analyze_mv_policy_input(
        novarocks_sql::compiler::SqlMvRefreshAnalysisContext {
            query: Box::new(query.clone()),
            current_database: current_database.to_owned(),
            catalog,
            functions: ports.function_catalog().as_ref(),
            sealed_functions: ports.sealed_functions().clone(),
            constant_policy: ports.constant_policy(),
            control:
                novarocks_query::preparation::planning::sql_compile_control_from_connector_request(
                    context,
                ),
            subject: novarocks_sql::compiler::CheckSubject::Explicit(caller),
        },
    )
    .map_err(MvApplicationError::from_compile)
}

fn not_supported(message: String) -> MvApplicationError {
    connector_error(ConnectorError::from_domain(
        ConnectorErrorKind::Unsupported,
        CatalogDdlFailure::NotSupported(message),
    ))
}

/// Authorization outcomes say nothing about the stored definition itself. Keep
/// them out of the analysis errors that mark a definition as stale.
pub(super) fn access_failure(error: SqlCompileError) -> MvApplicationError {
    match error {
        SqlCompileError::Analyze(error)
            if error.kind() == AnalyzeErrorKind::UnsupportedQueryShape =>
        {
            not_supported(error.message().to_owned())
        }
        // `wait_for_access` authors this only for an unavailable access source.
        SqlCompileError::Compilation(reason) => {
            connector_error(ConnectorError::new(ConnectorErrorKind::Unavailable, reason))
        }
        error => MvApplicationError::from_compile(error),
    }
}

#[cfg(test)]
mod tests;
