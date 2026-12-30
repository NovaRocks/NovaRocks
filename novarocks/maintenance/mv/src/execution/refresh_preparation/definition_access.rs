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

pub(crate) struct DefinitionAccess {
    pub checks: Box<[AccessRecord]>,
    pub storage: Vec<crate::domain::view_read::QualifiedMvStorageRead>,
    pub policy_storage: Vec<novarocks_sql::binding::SqlTableBindingId>,
}

// Design: ADR-0451 (docs/adr/ADR-0451-publish-materialized-view-inputs-by-occurrence.md)
/// Return only the data checks required by this particular expansion. The
/// unfiltered report remains the authority for policies and their dependencies.
#[expect(
    clippy::mutable_key_type,
    reason = "ConnectorIdentity hashes only immutable user and groups, excluding its allocation tracker"
)]
pub(crate) async fn definition_data_checks(
    io: &MvRefreshPreparationIo,
    ports: &IcebergMvCorePorts,
    captured: &super::async_original::MvCatalogCaptureOutput,
    root: &novarocks_sql::planning::mv::SqlMvCreatePersistenceFacts,
    report: &novarocks_sql::compiler::SqlMvPolicyAnalysis,
    context: &ConnectorRequestContext,
) -> Result<DefinitionAccess, MvApplicationError> {
    use crate::domain::view_read::{MvStorageReadCandidate, observe_mv_storage_candidate_in_query};
    use crate::freshness::MvReadFreshness;
    use std::collections::HashSet;
    let bindings = &captured.bindings;
    let views = bindings.mv.definition_views.lock().await.clone();
    let protected = policy_protected_views(&report.occurrences);
    // Only references sharing the exact catalog entry must keep the same
    // definition when a policy prevents storage substitution.
    let expanded = protected
        .iter()
        .filter_map(|&index| {
            report.access[index].relation().map(|read| {
                (
                    read.relation.clone(),
                    report.occurrences[index].catalog_subject.clone(),
                )
            })
        })
        .collect::<HashSet<_>>();
    let mut storage = Vec::new();
    let mut policy_storage = Vec::new();
    let mut stopped = HashSet::new();
    let mut checks = Vec::new();
    for (index, (record, site)) in report.access.iter().zip(&report.occurrences).enumerate() {
        if site
            .parent_view
            .is_some_and(|parent| stopped.contains(&parent))
        {
            stopped.insert(index);
            continue;
        }
        checks.push(record.clone());
        let Some(relation) = record.relation() else {
            continue;
        };
        let key = (relation.relation.clone(), site.catalog_subject.clone());
        let Some(view) = views.get(&key) else {
            continue;
        };
        let definition = &view.definition;
        if !definition.materialized || expanded.contains(&key) {
            continue;
        }
        let reader =
            novarocks_query::preparation::bindings::for_subject(context, &site.catalog_subject);
        let Some(candidate) =
            observe_mv_storage_candidate_in_query(view, bindings, reader.clone(), Some(io), |_| {
                true
            })
            .await
            .map_err(MvApplicationError::from_compile)?
        else {
            continue;
        };
        if !candidate.usable_refresh_dependency() || candidate.current.publication_policy_applied()
        {
            continue;
        }
        let query = crate::domain::refresh::definition::read_stored_mv_query(
            &definition.raw_sql,
            &definition.identity,
        )
        .map_err(|e| MvApplicationError::from_compile(e.into()))?;
        let catalog = captured.catalog.for_stored_definition(
            &definition.default_catalog,
            &definition.default_database,
            &site.definition_subject,
        );
        let local = crate::domain::analysis_adapter::analyze_mv_select_with_captured_catalog(
            Some(&definition.default_catalog),
            &catalog,
            &definition.default_database,
            &query,
            record.context.subject.clone(),
            ports.function_catalog().as_ref(),
            ports.sealed_functions().clone(),
            ports.constant_policy(),
            novarocks_query::preparation::planning::sql_compile_control_from_connector_request(
                context,
            ),
        )
        .map_err(MvApplicationError::from_compile)?;
        let sql = local
            .refresh_input
            .create_persistence_facts()
            .map_err(|e| MvApplicationError::from_compile(e.into()))?;
        if let Some(position) = site.definition_view {
            let dependency = root.view_dependencies().get(position).ok_or_else(|| {
                super::io_gate::contract_error("Missing MV subtree in declaration")
            })?;
            let projected = root
                .relation_occurrences()
                .iter()
                .filter(|leaf| leaf.view_path().contains(&position));
            if dependency.identity() != &definition.identity
                || !projected.map(|leaf| (leaf.binding(), leaf.choice())).eq(sql
                    .relation_occurrences()
                    .iter()
                    .map(|leaf| (leaf.binding(), leaf.choice())))
            {
                return Err(super::io_gate::contract_error(
                    "MV subtree differs from its original definition path",
                ));
            }
        }
        let proof = MvStorageReadCandidate::prove_sources(
            &candidate.current,
            ports.storage_observation(),
            &sql,
            bindings,
            reader.clone(),
            Some(io),
        )
        .await
        .map_err(MvApplicationError::from_compile)?;
        if proof.freshness != MvReadFreshness::Exact {
            continue;
        }
        let read = candidate
            .bind(
                ports.storage_observation(),
                bindings,
                None,
                Some(proof),
                reader,
            )
            .map_err(MvApplicationError::from_compile)?;
        if !matches!(
            site.purpose,
            novarocks_sql::compiler::SqlMvReadPurpose::Definition
        ) {
            policy_storage.push(novarocks_sql::planning::catalog::table_binding_id(
                &read.storage_table,
            ));
        }
        storage.push(read);
        stopped.insert(index);
    }
    Ok(DefinitionAccess {
        checks: checks.into_boxed_slice(),
        storage,
        policy_storage,
    })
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

fn policy_protected_views(
    occurrences: &[novarocks_sql::compiler::SqlMvAccessOccurrence],
) -> std::collections::HashSet<usize> {
    let mut protected = std::collections::HashSet::new();
    for occurrence in occurrences {
        if occurrence.prevents_substitution() {
            let mut parent = occurrence.parent_view;
            while let Some(index) = parent {
                protected.insert(index);
                parent = occurrences[index].parent_view;
            }
        }
    }
    protected
}
