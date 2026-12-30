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

//! Connector-facing table-maintenance execution.
//!
//! SQL parsing, application dispatch, and result encoding belong to
//! the Coordinator role application. Catalog, snapshot, file and commit truth belongs to
//! the Connector; this module only routes maintenance intents to it and shapes
//! the neutral outcome the coordinator reports.

use crate::metadata_maintenance::{MetadataMaintenanceCall, MetadataMaintenanceIntent};
use crate::runtime::TerminalError;
use crate::{MaintenanceActionOutcome, MaintenanceActionRequest, MaintenanceTarget};

pub(crate) async fn execute_action_with_ports(
    pending: &mut Option<MetadataMaintenanceCall>,
    request: MaintenanceActionRequest,
) -> Result<MaintenanceActionOutcome, TerminalError> {
    if let Some(call) = pending.as_mut()
        && let Some(intent) = call.trino_execute()
    {
        let matches = match (&request, intent) {
            (
                MaintenanceActionRequest::RollbackToSnapshot { target, .. },
                MetadataMaintenanceIntent::RollbackToSnapshot { .. },
            )
            | (
                MaintenanceActionRequest::DropExtendedStats { target },
                MetadataMaintenanceIntent::DropExtendedStats,
            )
            | (
                MaintenanceActionRequest::RewriteManifests {
                    use_caching: None,
                    spec_id: None,
                    target,
                },
                MetadataMaintenanceIntent::TrinoOptimizeManifests { .. },
            )
            | (
                MaintenanceActionRequest::ExpireSnapshots { target, .. },
                MetadataMaintenanceIntent::TrinoExpireSnapshots { .. },
            ) => {
                let selected_catalog_name =
                    novarocks_connector_types::CatalogName::parse(&target.catalog)
                        .map_err(TerminalError::from_original_cause)?;
                let table = novarocks_connector_types::ConnectorTableIdentity {
                    catalog_name: selected_catalog_name.clone(),
                    namespace: target.namespace.clone().into(),
                    table: target.table.clone().into(),
                };
                match (&request, intent) {
                    (
                        MaintenanceActionRequest::RollbackToSnapshot { snapshot_id, .. },
                        MetadataMaintenanceIntent::RollbackToSnapshot {
                            snapshot_id: frozen,
                        },
                    ) if snapshot_id != frozen => false,
                    (
                        MaintenanceActionRequest::ExpireSnapshots {
                            older_than_ms,
                            retain_last,
                            ..
                        },
                        MetadataMaintenanceIntent::TrinoExpireSnapshots {
                            older_than_ms: frozen_cutoff,
                            retain_last: frozen_retain_last,
                            ..
                        },
                    ) if *older_than_ms != Some(*frozen_cutoff)
                        || retain_last != frozen_retain_last =>
                    {
                        false
                    }
                    _ => call.matches(&selected_catalog_name, call.operation_id(), &table, intent),
                }
            }
            _ => false,
        };
        if !matches {
            return Err(TerminalError::pre_effect_failed(
                "EXECUTE differs from its retained metadata call",
            ));
        }
        return run_trino_metadata_procedure(call).await;
    }
    Err(TerminalError::pre_effect_failed(
        "EXECUTE requires its original metadata procedure call",
    ))
}

async fn run_trino_metadata_procedure(
    call: &mut MetadataMaintenanceCall,
) -> Result<MaintenanceActionOutcome, TerminalError> {
    use crate::ProcedureMetrics;
    use crate::metadata_maintenance::{
        KnownUncommittedMetadataMaintenance, MetadataMaintenanceSendState,
        ResolvedMetadataMaintenance,
    };
    use novarocks_connector_api::connector::ExternalMutationFinalization;

    let completion = crate::metadata_maintenance::resolve_metadata_maintenance(call).await;
    let completed = match completion {
        ResolvedMetadataMaintenance::KnownCommitted(completed) => completed,
        ResolvedMetadataMaintenance::KnownUncommitted {
            failure: KnownUncommittedMetadataMaintenance::Planning(error),
            ..
        } => {
            return Err(procedure_connector_terminal(
                error,
                TerminalError::pre_effect_failed,
            ));
        }
        ResolvedMetadataMaintenance::KnownUncommitted {
            failure: KnownUncommittedMetadataMaintenance::Connector(failure),
            cleanup,
        } => {
            let detail = novarocks_catalog::connector::mutation::known_uncommitted_message(
                &failure, &cleanup,
            );
            return Err(procedure_mutation_terminal(
                failure,
                detail,
                TerminalError::known_uncommitted,
            ));
        }
        ResolvedMetadataMaintenance::CommitUnknown { failure } => {
            let detail = failure.to_string();
            return Err(procedure_mutation_terminal(
                failure,
                detail,
                TerminalError::commit_unknown,
            ));
        }
        ResolvedMetadataMaintenance::ContractFailure {
            error,
            send_state: MetadataMaintenanceSendState::ConfirmedNotSent,
        } => {
            return Err(procedure_connector_terminal(
                error,
                TerminalError::pre_effect_failed,
            ));
        }
        ResolvedMetadataMaintenance::ContractFailure {
            error,
            send_state: MetadataMaintenanceSendState::PossiblySent,
        } => {
            return Err(procedure_connector_terminal(
                error,
                TerminalError::commit_unknown,
            ));
        }
    };
    let summary = completed.receipt.summary();
    tracing::info!(
        operation=?call.operation_id(),effect=?completed.effect,
        finalization_failed=matches!(completed.finalization,ExternalMutationFinalization::Failed(_)),
        cleanup_incomplete=summary.cleanup_failed>0 || matches!(completed.cleanup,ExternalMutationFinalization::Failed(_)),
        cleanup_failed=summary.cleanup_failed,cleanup_succeeded=summary.cleanup_succeeded,affected_versions=summary.affected_versions,
        "Finished metadata maintenance procedure"
    );
    if let ExternalMutationFinalization::Failed(failure) = completed.finalization {
        let detail = failure.to_string();
        return Err(procedure_mutation_terminal(
            failure,
            detail,
            TerminalError::known_committed_finalization_failed,
        ));
    }
    let metrics = if let Some(count) = summary.removed_statistics_count {
        Some(
            ProcedureMetrics::from_counts([("removed_statistics_count", count)])
                .map_err(TerminalError::known_committed_finalization_failed)?,
        )
    } else {
        summary
            .manifest_rewrite_metrics
            .map(|metrics| {
                ProcedureMetrics::from_counts([
                    ("rewritten_manifests_count", metrics.rewritten),
                    ("added_manifests_count", metrics.added),
                    ("kept_manifests_count", metrics.kept),
                    (
                        "processed_manifest_entries_count",
                        metrics.processed_entries,
                    ),
                ])
            })
            .transpose()
            .map_err(TerminalError::known_committed_finalization_failed)?
    };
    Ok(MaintenanceActionOutcome::Procedure { metrics })
}

pub(crate) fn retention_format_error(
    terminal: TerminalError,
    procedure: &'static str,
    target: &MaintenanceTarget,
) -> TerminalError {
    use novarocks_connector_types::{ConnectorError, ConnectorTableFormatVersionUnsupported};
    use novarocks_failure_types::{BoundedDetail, SharedFailureCause};
    use std::error::Error as _;

    if terminal.state != crate::runtime::MaintenanceJobState::PreEffectFailed {
        return terminal;
    }
    let Some(cause) = terminal.failure_cause.as_ref() else {
        return terminal;
    };
    let typed = cause
        .downcast_ref::<ConnectorTableFormatVersionUnsupported>()
        .or_else(|| {
            cause
                .downcast_ref::<ConnectorError>()?
                .source()?
                .downcast_ref::<SharedFailureCause>()?
                .downcast_ref::<ConnectorTableFormatVersionUnsupported>()
        });
    let Some(&ConnectorTableFormatVersionUnsupported(version)) = typed else {
        return terminal;
    };
    let detail = format!(
        "{procedure} is not supported for Iceberg table format version > 3. Table {}.{} format version is {version}.",
        target.namespace, target.table,
    );
    TerminalError::pre_effect_failed(detail.clone()).with_failure_cause(Some(
        SharedFailureCause::from_bounded_detail(
            ConnectorTableFormatVersionUnsupported(version),
            BoundedDetail::truncating(&detail),
        ),
    ))
}

pub(crate) fn invalid_procedure_error(
    terminal: &TerminalError,
) -> Option<novarocks_query::session_error::QueryServiceError> {
    use crate::runtime::MaintenanceJobState;
    use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
    if terminal.state != MaintenanceJobState::PreEffectFailed {
        return None;
    }
    let cause = terminal.failure_cause.as_ref()?;
    let error = cause.downcast_ref::<ConnectorError>()?;
    if error.kind() != ConnectorErrorKind::InvalidRequest {
        return None;
    }
    let message = error.public_failure_detail()?;
    Some(novarocks_query::sql::table_procedure::invalid_procedure_request(cause.clone(), message))
}

fn procedure_mutation_terminal(
    failure: novarocks_connector_api::connector::ConnectorMutationFailure,
    detail: String,
    terminal: impl FnOnce(String) -> TerminalError,
) -> TerminalError {
    match failure.connector_source().cloned() {
        Some(error) => procedure_connector_terminal(error, terminal),
        None => terminal(detail).with_failure_cause(Some(
            novarocks_failure_types::SharedFailureCause::from_static_detail(
                failure,
                "Iceberg table procedure failed",
            ),
        )),
    }
}

pub(super) fn procedure_connector_terminal(
    error: novarocks_connector_types::ConnectorError,
    terminal: impl FnOnce(String) -> TerminalError,
) -> TerminalError {
    use novarocks_failure_types::{BoundedDetail, SharedFailureCause};
    let detail = error
        .public_failure_detail()
        .unwrap_or("Iceberg table procedure failed")
        .to_owned();
    terminal(detail.clone()).with_failure_cause(Some(SharedFailureCause::from_bounded_detail(
        error,
        BoundedDetail::truncating(&detail),
    )))
}
