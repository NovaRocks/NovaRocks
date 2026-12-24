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

use std::sync::Arc;

use novarocks_access_control::{AccessError, AccessSubject};
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::{
    ConnectorCurrentView, ConnectorError, ConnectorErrorKind, ViewExecutionMode,
};
use novarocks_failure_types::connector_reason::CatalogDdlFailure;
use novarocks_sql::analyze_error::AnalyzeErrorKind;
use novarocks_sql::compiler::{AccessRecord, SqlCompileError};

use super::io_gate::{MvRefreshPreparationIo, connector_error, contract_error};
use crate::mv::domain::application::MvApplicationError;
use crate::mv::domain::iceberg_refresh::IcebergMvCorePorts;

/// Fixed when the statement first reads this public view. SET AUTHORIZATION
/// keeps the view version, so a running refresh keeps its original owner.
pub(super) struct DefinitionAccess {
    view: ([u8; 16], i32),
    owner: AccessSubject,
}

impl MvRefreshPreparationIo {
    /// The current owner and its current groups, resolved before any analysis.
    pub(crate) async fn definition_owner(
        &self,
        source: &IcebergMvCorePorts,
        public: &ConnectorCurrentView,
        context: &ConnectorRequestContext,
    ) -> Result<AccessSubject, MvApplicationError> {
        let view = (public.version.uuid, public.version.version_id);
        if let Some(owner) = self
            .definition_access()
            .as_ref()
            .filter(|access| access.view == view)
            .map(|access| access.owner.clone())
        {
            return Ok(owner);
        }
        let metadata = public
            .metadata
            .as_ref()
            .map_err(|error| connector_error(error.clone()))?;
        let name = || {
            format!(
                "{}.{}.{}",
                public.identity.catalog_name.as_str(),
                public.identity.namespace,
                public.identity.view
            )
        };
        let owner = match &metadata.execution_mode {
            ViewExecutionMode::Invoker => {
                return Err(not_supported(format!(
                    "Materialized view '{}' does not have an owner; run ALTER MATERIALIZED VIEW \
                     ... SET AUTHORIZATION or CREATE OR REPLACE MATERIALIZED VIEW before \
                     refreshing it",
                    name()
                )));
            }
            ViewExecutionMode::Definer { owner } if owner.trim().is_empty() => {
                return Err(access_failure(SqlCompileError::access(
                    AccessError::Denied(format!(
                        "Materialized view '{}' has a blank owner; run ALTER MATERIALIZED VIEW \
                         ... SET AUTHORIZATION before refreshing it",
                        name()
                    )),
                    novarocks_sql_parser::SYNTHETIC,
                )));
            }
            ViewExecutionMode::Definer { owner } => owner.clone(),
        };
        let owner = self
            .resolve_owner(
                owner,
                source.connector_control_host().user_groups(),
                context.stop().clone(),
            )
            .await
            .map_err(access_failure)?;
        *self.definition_access() = Some(DefinitionAccess {
            view,
            owner: owner.clone(),
        });
        Ok(owner)
    }

    /// A later analysis of the same definition cannot fall back to the caller.
    pub(crate) fn fixed_definition_owner(&self) -> Result<AccessSubject, MvApplicationError> {
        self.definition_access()
            .as_ref()
            .map(|access| access.owner.clone())
            .ok_or_else(|| {
                contract_error("MV definition analysis has no resolved materialized view owner")
            })
    }

    /// `refresh_owner` names the principal of a stored definition. CREATE checks
    /// its caller and keeps the ordinary denial text and source position.
    pub(crate) async fn check_definition_access(
        &self,
        source: &IcebergMvCorePorts,
        records: &[AccessRecord],
        refresh_owner: Option<&AccessSubject>,
        context: &ConnectorRequestContext,
    ) -> Result<(), MvApplicationError> {
        if records.is_empty() {
            return Ok(());
        }
        let access = crate::query_execution::completion_facts::caller_access(
            context,
            source.connector_control_host().access_control(),
        )
        .map_err(MvApplicationError::from_compile)?;
        self.check_access(
            records.into(),
            access,
            refresh_owner.map(|owner| Arc::clone(owner.user())),
            context.stop().clone(),
        )
        .await
        .map_err(access_failure)
    }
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
