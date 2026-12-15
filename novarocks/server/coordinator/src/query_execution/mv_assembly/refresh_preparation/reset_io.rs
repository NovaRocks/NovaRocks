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

use crate::mv::domain::{
    application::{MvApplicationError, MvApplicationErrorKind},
    iceberg_refresh::IcebergMvCorePorts,
};
use novarocks_connector_api::connector::{
    CommitConclusion, ConnectorCatalogMutationOperation, ConnectorCatalogMutationReceiving,
    ConnectorControlPlanningPin, ConnectorDocumentManagementOperation, ConnectorOperationControl,
    ConnectorRequestContext, ExternalMutationEffect, ExternalMutationFinalization,
    ExternalMutationOutcome,
};
use novarocks_connector_types::ConnectorMutationOperationId;
use novarocks_mv::{
    management::{
        EffectDisposition, EffectIdentity, EffectResponsibility, EffectScope, ManagementRequest,
    },
    persistence::{
        aggregate_state::AggregateStateBinding, keyed_documents::MvKeyedObservedCurrentDocuments,
    },
};
use novarocks_query::api::StatementExternalEffectDisposition as StatementEffect;

#[derive(Default)]
pub(super) struct ResetEffects {
    publication: ConnectorCatalogMutationReceiving,
    purge: ConnectorCatalogMutationReceiving,
    settled: std::sync::Mutex<Option<EffectDisposition>>,
}

pub(crate) struct ResetAggregateCleanup {
    pub(crate) retired_after_commit: Option<AggregateStateBinding>,
    pub(crate) new_if_uncommitted: Option<AggregateStateBinding>,
}

impl ResetEffects {
    pub(super) fn foreign_exit_unproven(&self) -> bool {
        self.publication.foreign_exit_unproven() || self.purge.foreign_exit_unproven()
    }

    pub(super) fn effect(&self) -> Option<StatementEffect> {
        fn effect(receiving: &ConnectorCatalogMutationReceiving) -> Option<StatementEffect> {
            let raw = receiving.observation();
            match raw.validated_outcome() {
                Some(Ok(ExternalMutationOutcome::KnownCommitted {
                    effect: ExternalMutationEffect::Applied,
                    ..
                })) => Some(StatementEffect::KnownCommitted),
                Some(Ok(ExternalMutationOutcome::KnownUncommitted { .. })) => {
                    Some(StatementEffect::KnownUncommitted)
                }
                Some(Ok(ExternalMutationOutcome::CommitUnknown { .. })) => {
                    Some(StatementEffect::CommitUnknown)
                }
                Some(Ok(_)) => None,
                _ if raw.provider_call_started() => Some(StatementEffect::CommitUnknown),
                _ => None,
            }
        }
        let publication = (*self.settled.lock().unwrap_or_else(|p| p.into_inner()))
            .map(|settled| match settled {
                EffectDisposition::KnownCommitted => StatementEffect::KnownCommitted,
                EffectDisposition::KnownUncommitted => StatementEffect::KnownUncommitted,
                EffectDisposition::CommitUnknown => StatementEffect::CommitUnknown,
            })
            .or_else(|| effect(&self.publication));
        StatementEffect::combine(publication, effect(&self.purge))
    }
}

pub(super) async fn reset_storage(
    source: &IcebergMvCorePorts,
    planning: &ConnectorControlPlanningPin,
    observed: &MvKeyedObservedCurrentDocuments,
    operation_id: ConnectorMutationOperationId,
    operation: ConnectorCatalogMutationOperation,
    context: ConnectorRequestContext,
    effects: &ResetEffects,
    cleanup: ResetAggregateCleanup,
    cancelled: impl std::future::Future<Output = ()>,
) -> Result<(), MvApplicationError> {
    use super::io_gate::provider_error;
    let entrance = source.management_entrance().map_err(invalid)?;
    let runtime = planning.control_runtime_id();
    entrance.bind_named_current(observed, runtime);
    let mut management = entrance
        .acquire_async(
            ManagementRequest::try_new(
                observed.management_target.catalog().clone(),
                observed.view.table.clone(),
                Some(observed.view.object_id.clone()),
                ConnectorDocumentManagementOperation::Publication,
                Some(observed.management_dependencies(runtime)),
                EffectScope::CATALOG_COMMIT,
            )
            .map_err(|error| invalid(error.to_string()))?,
            cancelled,
        )
        .await
        .map_err(|error| invalid(error.to_string()))?;
    context
        .original_operation_control()
        .check_active()
        .map_err(provider_error)?;
    let documents = planning
        .derive_document_storage_lease()
        .map_err(provider_error)?;
    let lease = planning.derive_mutation_lease().map_err(provider_error)?;
    let receiving = &effects.publication;
    management
        .mark_send_possible(EffectResponsibility::new(
            EffectIdentity::from_bytes(operation_id.to_bytes()),
            observed.management_target.clone(),
            entrance.incarnation().clone(),
            EffectScope::CATALOG_COMMIT,
            crate::mv::domain::staged_create::now_management_timestamp().map_err(invalid)?,
        ))
        .map_err(|error| invalid(error.to_string()))?;
    let call = lease
        .execute_operation_async_in(operation_id, operation, context.clone(), receiving)
        .await;
    let (outcome, provider_call_started) = {
        let seen = receiving.observation();
        (
            seen.validated_outcome()
                .map(|result| result.cloned().map_err(Clone::clone)),
            seen.provider_call_started(),
        )
    };
    let (disposition, result) = match outcome {
        Some(Ok(ExternalMutationOutcome::KnownCommitted {
            effect: ExternalMutationEffect::Applied,
            finalization,
            ..
        })) => {
            let result = match finalization {
                ExternalMutationFinalization::Complete => Ok(()),
                ExternalMutationFinalization::Failed(error) => Err(mutation_error(
                    MvApplicationErrorKind::KnownCommittedFinalizeFailed,
                    error,
                )),
            };
            (EffectDisposition::KnownCommitted, result)
        }
        Some(Ok(ExternalMutationOutcome::KnownUncommitted { failure, .. })) => (
            EffectDisposition::KnownUncommitted,
            Err(rejected_reset(failure)),
        ),
        Some(Ok(ExternalMutationOutcome::CommitUnknown { failure, evidence })) => {
            let request = crate::mv::domain::staged_create::keyed_request(
                &documents,
                observed.view.table.clone(),
                observed.view.object_id.clone(),
                context.clone().after_external_effect(),
            );
            let verdict =
                match documents.decode_mv_storage_reset_evidence(request.clone(), evidence) {
                    Ok(evidence) => {
                        documents
                            .resolve_keyed_commit_async(request, evidence)
                            .await
                    }
                    Err(error) => Err(error),
                };
            match verdict {
                Ok(CommitConclusion::Committed(_)) => (EffectDisposition::KnownCommitted, Ok(())),
                Ok(CommitConclusion::NotCommitted(_)) => (
                    EffectDisposition::KnownUncommitted,
                    Err(rejected_reset(failure)),
                ),
                Ok(CommitConclusion::InvalidatedUndetermined | CommitConclusion::StillUnknown)
                | Err(_) => (
                    EffectDisposition::CommitUnknown,
                    Err(mutation_error(
                        MvApplicationErrorKind::CommitUnknown,
                        failure,
                    )),
                ),
            }
        }
        _ if provider_call_started => (
            EffectDisposition::CommitUnknown,
            Err(MvApplicationError::new(
                MvApplicationErrorKind::CommitUnknown,
                "MV storage reset has no conclusive terminal receipt",
            )),
        ),
        _ => (
            EffectDisposition::KnownUncommitted,
            Err(call.err().map_or_else(
                || invalid("MV storage reset has no terminal receipt"),
                provider_error,
            )),
        ),
    };
    *effects.settled.lock().unwrap_or_else(|p| p.into_inner()) = Some(disposition);
    management
        .record_terminal_in_place(disposition)
        .map_err(|error| invalid(error.to_string()))?;
    let retire = match disposition {
        EffectDisposition::KnownCommitted => cleanup.retired_after_commit,
        EffectDisposition::KnownUncommitted => cleanup.new_if_uncommitted,
        EffectDisposition::CommitUnknown => None,
    };
    if let Some(state) = retire {
        let context = receiving
            .observation()
            .finalization_context()
            .and_then(|context| context.as_ref().ok().cloned())
            .unwrap_or_else(|| context.after_external_effect());
        let original = &observed.view;
        if let Err(error) =
            crate::mv::domain::staged_create::reset_storage::purge_exact_aggregate_storage(
                planning,
                &documents,
                &original.table,
                &original.object_id,
                &state,
                context,
                &effects.purge,
            )
            .await
        {
            tracing::warn!(table = ?state.state_table(&original.table), uuid = %state.table_uuid, %error,
                "MV refresh could not purge its retired or unused aggregate state table");
        }
    }
    result
}

fn mutation_error(
    kind: MvApplicationErrorKind,
    error: novarocks_connector_api::connector::ConnectorMutationFailure,
) -> MvApplicationError {
    let cause = novarocks_failure_types::SharedFailureCause::new(error);
    MvApplicationError::new(kind, cause.detail()).with_original_failure(cause)
}

fn rejected_reset(
    failure: novarocks_connector_api::connector::ConnectorMutationFailure,
) -> MvApplicationError {
    use novarocks_connector_api::connector::ConnectorMutationFailureKind;
    let kind = if failure.kind() == ConnectorMutationFailureKind::Conflict {
        MvApplicationErrorKind::BindingInvalidated
    } else {
        MvApplicationErrorKind::Engine
    };
    mutation_error(kind, failure)
}

fn invalid(message: impl Into<String>) -> MvApplicationError {
    MvApplicationError::new(MvApplicationErrorKind::InvalidRequest, message)
}
