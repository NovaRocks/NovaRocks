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

//! Connector-neutral application bridge for one FE-only metadata maintenance operation.
//!
//! The bridge owns the exact-generation lease, send certainty and original
//! terminal outcome. Connector-specific maintenance planning, durable
//! artifacts, markers and external mutation all remain behind the SPI.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use novarocks_connector_api::connector::{
    ConnectorExpireSnapshotsExecute, ConnectorMetadataMaintenanceExecuteRequest,
    ConnectorMetadataMaintenanceExecution, ConnectorMetadataMaintenanceOperation,
    ConnectorMetadataMaintenanceOutcome, ConnectorMetadataMaintenancePlan,
    ConnectorMetadataMaintenanceReceipt, ConnectorMetadataMaintenanceSession,
    ConnectorMutationFailure, ConnectorMutationFailureKind, ConnectorRequestContext,
    ConnectorTableRequest, ConnectorTableResolution, ExternalMutationEffect,
    ExternalMutationFinalization, ExternalMutationOutcome,
};
#[cfg(test)]
use novarocks_connector_api::connector::{
    ConnectorMaxCompactableDataFilesRequest, ConnectorMetadataMaintenanceResolver,
};
use novarocks_connector_types::{
    CatalogName, ConnectorError, ConnectorErrorKind, ConnectorMutationOperationId,
    ConnectorTableHandle, ConnectorTableIdentity,
};

#[cfg(test)]
use novarocks_query::engine_error::EngineError;

/// Statement-level intent before loading a connector-owned table handle on the
/// exact maintenance lease.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MetadataMaintenanceIntent {
    RollbackToSnapshot {
        snapshot_id: i64,
    },
    DropExtendedStats,
    RefreshSnapshotExpiry {
        handle: ConnectorTableHandle,
        target: novarocks_connector_api::connector::ConnectorMvMaintenanceTarget,
        older_than_ms: i64,
        max_snapshots_to_expire: u32,
    },
    TrinoOptimizeManifests {
        mv_target: Option<novarocks_connector_api::connector::ConnectorMvMaintenanceTarget>,
    },
    TrinoExpireSnapshots {
        mv_target: Option<novarocks_connector_api::connector::ConnectorMvMaintenanceTarget>,
        older_than_ms: i64,
        retain_last: Option<u32>,
        inputs: ConnectorExpireSnapshotsExecute,
    },
}

impl MetadataMaintenanceIntent {
    fn into_operation(
        self,
        table: ConnectorTableHandle,
    ) -> Result<ConnectorMetadataMaintenanceOperation, ConnectorError> {
        match self {
            Self::RollbackToSnapshot { snapshot_id } => Ok(
                ConnectorMetadataMaintenanceOperation::SetCurrentSnapshot { table, snapshot_id },
            ),
            Self::DropExtendedStats => {
                Ok(ConnectorMetadataMaintenanceOperation::RemoveTableStatistics { table })
            }
            Self::RefreshSnapshotExpiry {
                target,
                older_than_ms,
                max_snapshots_to_expire,
                ..
            } => ConnectorMetadataMaintenanceOperation::refresh_snapshot_expiry(
                table,
                target,
                older_than_ms,
                max_snapshots_to_expire,
            ),
            Self::TrinoOptimizeManifests { mv_target } => {
                let operation = ConnectorMetadataMaintenanceOperation::optimize_manifests(table);
                Ok(match mv_target {
                    Some(target) => operation.try_with_mv_target(target)?,
                    None => operation,
                })
            }
            Self::TrinoExpireSnapshots {
                mv_target,
                older_than_ms,
                retain_last,
                inputs,
            } => {
                let operation = ConnectorMetadataMaintenanceOperation::expire_snapshots(
                    table,
                    older_than_ms,
                    retain_last,
                    inputs,
                )?;
                Ok(match mv_target {
                    Some(target) => operation.try_with_mv_target(target)?,
                    None => operation,
                })
            }
        }
    }
}

#[derive(Clone, Debug)]
pub struct CompletedMetadataMaintenance {
    pub effect: ExternalMutationEffect,
    pub receipt: ConnectorMetadataMaintenanceReceipt,
    pub finalization: ExternalMutationFinalization,
    /// Diagnostic cleanup, independent of necessary business finalization.
    pub cleanup: ExternalMutationFinalization,
}

/// Planning never crosses the send boundary, whereas an explicit connector
/// outcome did. Preserve this distinction for the durable operation owner.
#[derive(Clone, Debug)]
pub enum KnownUncommittedMetadataMaintenance {
    Planning(ConnectorError),
    Connector(ConnectorMutationFailure),
}

impl fmt::Display for KnownUncommittedMetadataMaintenance {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Planning(error) => write!(formatter, "{error}"),
            Self::Connector(failure) => write!(formatter, "{failure}"),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MetadataMaintenanceSendState {
    ConfirmedNotSent,
    PossiblySent,
}

/// Terminal application view after a single execute, or an exact-generation
/// reconcile. `CommitUnknown` remains durable-operation work; it is not an
/// invitation to send the maintenance action again.
#[derive(Clone, Debug)]
pub enum ResolvedMetadataMaintenance {
    KnownCommitted(Box<CompletedMetadataMaintenance>),
    KnownUncommitted {
        failure: KnownUncommittedMetadataMaintenance,
        cleanup: ExternalMutationFinalization,
    },
    CommitUnknown {
        failure: ConnectorMutationFailure,
    },
    ContractFailure {
        error: ConnectorError,
        send_state: MetadataMaintenanceSendState,
    },
}

type MaintenancePreparation = Pin<
    Box<
        dyn Future<Output = Result<MetadataMaintenanceSession, ResolvedMetadataMaintenance>> + Send,
    >,
>;

/// The original durable-operation owner stores this call before polling it.
/// Cancelling a borrowed wait leaves preparation, the exact lease and execution
/// handle in this same field; it is not permission to create another call.
pub struct MetadataMaintenanceCall {
    maintenance_session: ConnectorMetadataMaintenanceSession,
    table: ConnectorTableIdentity,
    operation_id: ConnectorMutationOperationId,
    intent: MetadataMaintenanceIntent,
    #[expect(
        dead_code,
        reason = "Retains the original request scope and authority until this stable call is dropped"
    )]
    context: ConnectorRequestContext,
    preparation: Option<MaintenancePreparation>,
    preparation_poll_unproven: bool,
    session: Option<MetadataMaintenanceSession>,
    failure: Option<ResolvedMetadataMaintenance>,
}

impl MetadataMaintenanceCall {
    /// Pure lease/identity validation and stable future construction. No I/O is
    /// polled until this value has been installed in the caller's original row.
    #[cfg(test)]
    pub fn try_new(
        resolver: &dyn ConnectorMetadataMaintenanceResolver,
        catalog_name: &CatalogName,
        operation_id: ConnectorMutationOperationId,
        table: ConnectorTableIdentity,
        intent: MetadataMaintenanceIntent,
        context: ConnectorRequestContext,
    ) -> Result<Self, ResolvedMetadataMaintenance> {
        if matches!(
            intent,
            MetadataMaintenanceIntent::RefreshSnapshotExpiry { .. }
        ) {
            return Err(contract_failure(
                ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "refresh expiry requires the original maintenance session",
                ),
                MetadataMaintenanceSendState::ConfirmedNotSent,
            ));
        }
        if &table.catalog_name != catalog_name {
            return Err(contract_failure(
                ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "connector metadata maintenance table does not belong to requested catalog",
                ),
                MetadataMaintenanceSendState::ConfirmedNotSent,
            ));
        }
        let maintenance_session = resolver
            .acquire_current_metadata_maintenance(catalog_name)
            .map_err(|error| {
                contract_failure(error, MetadataMaintenanceSendState::ConfirmedNotSent)
            })?;
        Self::try_new_on_session(maintenance_session, operation_id, table, intent, context)
    }

    pub fn try_new_on_session(
        maintenance_session: ConnectorMetadataMaintenanceSession,
        operation_id: ConnectorMutationOperationId,
        table: ConnectorTableIdentity,
        intent: MetadataMaintenanceIntent,
        context: ConnectorRequestContext,
    ) -> Result<Self, ResolvedMetadataMaintenance> {
        if maintenance_session.descriptor().catalog_name != table.catalog_name {
            return Err(contract_failure(
                ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "connector metadata maintenance table does not belong to retained catalog",
                ),
                MetadataMaintenanceSendState::ConfirmedNotSent,
            ));
        }
        let preparation = Box::pin(MetadataMaintenanceSession::plan_on_session(
            maintenance_session.clone(),
            operation_id,
            table.clone(),
            intent.clone(),
            context.clone(),
        ));
        Ok(Self {
            maintenance_session,
            table,
            operation_id,
            intent,
            context,
            preparation: Some(preparation),
            preparation_poll_unproven: false,
            session: None,
            failure: None,
        })
    }

    pub fn has_applied_publication(&self) -> bool {
        self.session
            .as_ref()
            .and_then(|session| session.connector_outcome.as_ref())
            .is_some_and(|outcome| {
                matches!(
                    outcome,
                    Ok(ExternalMutationOutcome::KnownCommitted {
                        effect: ExternalMutationEffect::Applied,
                        ..
                    })
                )
            })
    }

    pub fn cleanup_responsibility(
        &self,
    ) -> novarocks_connector_api::connector::ConnectorMetadataCleanupResponsibility {
        use novarocks_connector_api::connector::ConnectorMetadataCleanupResponsibility as R;
        if let Some(session) = &self.session {
            if let Some(execution) = &session.execution {
                return execution.cleanup_responsibility();
            }
            // Only a proven pre-send failure without an execution can
            // have no produced objects. Absence alone is not that proof.
            return match &session.resolved {
                Some(
                    ResolvedMetadataMaintenance::KnownUncommitted {
                        cleanup: ExternalMutationFinalization::Complete,
                        ..
                    }
                    | ResolvedMetadataMaintenance::ContractFailure {
                        send_state: MetadataMaintenanceSendState::ConfirmedNotSent,
                        ..
                    },
                ) => R::Disposed,
                _ => R::Retained,
            };
        }
        match &self.failure {
            Some(
                ResolvedMetadataMaintenance::KnownUncommitted {
                    cleanup: ExternalMutationFinalization::Complete,
                    ..
                }
                | ResolvedMetadataMaintenance::ContractFailure {
                    send_state: MetadataMaintenanceSendState::ConfirmedNotSent,
                    ..
                },
            ) if self.preparation.is_none() && !self.preparation_poll_unproven => R::Disposed,
            _ => R::Retained,
        }
    }

    pub(crate) fn is_trino_expiry(&self) -> bool {
        matches!(
            self.intent,
            MetadataMaintenanceIntent::TrinoExpireSnapshots { .. }
        )
    }

    pub(crate) fn trino_execute(&self) -> Option<&MetadataMaintenanceIntent> {
        match &self.intent {
            MetadataMaintenanceIntent::RefreshSnapshotExpiry { .. } => None,
            intent => Some(intent),
        }
    }

    pub fn interrupted_refresh_outcome(
        &self,
        error: ConnectorError,
    ) -> ResolvedMetadataMaintenance {
        if let Some(Ok(outcome)) = self.retained_outcome() {
            return project_terminal_outcome(outcome_after_frame_failure(outcome, &error));
        }
        let sent = self
            .session
            .as_ref()
            .is_some_and(|session| session.execution.is_some() || session.execution_begin_unproven);
        contract_failure(
            error,
            if sent {
                MetadataMaintenanceSendState::PossiblySent
            } else {
                MetadataMaintenanceSendState::ConfirmedNotSent
            },
        )
    }

    /// A business receipt cannot close an outstanding execution. Resume the
    /// original source directly, bypassing the cached business projection. A
    /// poisoned frame has already failed and must never be polled again.
    pub fn poll_refresh_exit(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        use novarocks_connector_api::connector::ConnectorMetadataCleanupResponsibility as R;
        if self.cleanup_responsibility() == R::Disposed {
            return Poll::Ready(Ok(()));
        }
        let unproven = || {
            ConnectorError::new(
                ConnectorErrorKind::Internal,
                "MV snapshot expiry returned without disposal or a live execution wait",
            )
        };
        let session = self.session.as_mut().ok_or_else(unproven)?;
        if let Some(Err(error)) = &session.connector_outcome {
            return Poll::Ready(Err(error.clone()));
        }
        let execution = session.execution.as_mut().ok_or_else(unproven)?;
        std::task::ready!(execution.poll_result(cx))?;
        if execution.cleanup_responsibility() == R::Disposed {
            Poll::Ready(Ok(()))
        } else {
            // Pending is the only progress registration on this source.
            // A second terminal response with retained custody is not a wait.
            Poll::Ready(Err(unproven()))
        }
    }

    pub fn operation_id(&self) -> ConnectorMutationOperationId {
        self.operation_id
    }

    pub fn matches(
        &self,
        selected_catalog_name: &CatalogName,
        operation_id: ConnectorMutationOperationId,
        table: &ConnectorTableIdentity,
        intent: &MetadataMaintenanceIntent,
    ) -> bool {
        self.maintenance_session.descriptor().catalog_name == *selected_catalog_name
            && self.operation_id == operation_id
            && self.table == *table
            && self.intent == *intent
    }

    fn poll_prepared(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), ResolvedMetadataMaintenance>> {
        if self.preparation_poll_unproven {
            return Poll::Ready(Err(contract_failure(
                ConnectorError::new(
                    ConnectorErrorKind::Internal,
                    "metadata maintenance preparation did not prove actual exit",
                ),
                MetadataMaintenanceSendState::ConfirmedNotSent,
            )));
        }
        if let Some(failure) = &self.failure {
            return Poll::Ready(Err(failure.clone()));
        }
        if self.session.is_some() {
            return Poll::Ready(Ok(()));
        }
        // If foreign poll or Drop unwinds, the future/session remains in this
        // original call, and subsequent callers cannot repoll an unwound F.
        self.preparation_poll_unproven = true;
        let result = self
            .preparation
            .as_mut()
            .expect("preparation is installed")
            .as_mut()
            .poll(cx);
        match result {
            Poll::Pending => {
                self.preparation_poll_unproven = false;
                Poll::Pending
            }
            Poll::Ready(result) => {
                match result {
                    Ok(session) => self.session = Some(session),
                    Err(failure) => self.failure = Some(failure),
                }
                let retired = self.preparation.take();
                drop(retired);
                self.preparation_poll_unproven = false;
                Poll::Ready(self.failure.clone().map_or(Ok(()), Err))
            }
        }
    }

    pub async fn resolve(&mut self) -> ResolvedMetadataMaintenance {
        if let Err(failure) = std::future::poll_fn(|cx| self.poll_prepared(cx)).await {
            return failure;
        }
        self.session
            .as_mut()
            .expect("prepared session is stable")
            .execute()
            .await
    }

    /// Original connector facts remain inspectable after an interrupted owner frame. They never authorize another physical send.
    pub fn retained_outcome(
        &self,
    ) -> Option<Result<ConnectorMetadataMaintenanceOutcome, ConnectorError>> {
        self.session
            .as_ref()
            .and_then(MetadataMaintenanceSession::retained_outcome)
    }
    /// Publication classification from the original retained connector fact.
    /// It grants no cleanup/exit proof and never sends another operation.
    pub fn publication_disposition(
        &self,
    ) -> Option<novarocks_connector_types::LakePublicationDisposition> {
        use novarocks_connector_types::LakePublicationDisposition as D;
        if let Some(Ok(outcome)) = self.retained_outcome() {
            return Some(match outcome {
                ExternalMutationOutcome::KnownCommitted { .. } => D::KnownCommitted,
                ExternalMutationOutcome::KnownUncommitted { .. } => D::KnownUncommitted,
                ExternalMutationOutcome::CommitUnknown { .. } => D::CommitUnknown,
            });
        }
        // Retained connector terminal above wins even after frame/Drop failure.
        // Installed execution or an interrupted begin is possibly sent.
        if self
            .session
            .as_ref()
            .is_some_and(|session| session.execution.is_some() || session.execution_begin_unproven)
        {
            return Some(D::CommitUnknown);
        }
        let resolved = self
            .failure
            .as_ref()
            .or_else(|| self.session.as_ref().and_then(|s| s.resolved.as_ref()))?;
        match resolved {
            ResolvedMetadataMaintenance::KnownCommitted(_) => Some(D::KnownCommitted),
            ResolvedMetadataMaintenance::KnownUncommitted { .. } => Some(D::KnownUncommitted),
            ResolvedMetadataMaintenance::CommitUnknown { .. } => Some(D::CommitUnknown),
            ResolvedMetadataMaintenance::ContractFailure {
                send_state: MetadataMaintenanceSendState::ConfirmedNotSent,
                ..
            } => Some(D::KnownUncommitted),
            ResolvedMetadataMaintenance::ContractFailure { .. } => Some(D::CommitUnknown),
        }
    }
}

pub async fn resolve_metadata_maintenance(
    call: &mut MetadataMaintenanceCall,
) -> ResolvedMetadataMaintenance {
    call.resolve().await
}

#[cfg(test)]
pub async fn execute_metadata_maintenance(
    call: &mut MetadataMaintenanceCall,
) -> Result<CompletedMetadataMaintenance, String> {
    completed_projection(call.resolve().await)
}

#[cfg(test)]
fn completed_projection(
    result: ResolvedMetadataMaintenance,
) -> Result<CompletedMetadataMaintenance, String> {
    match result {
        ResolvedMetadataMaintenance::KnownCommitted(completed) => {
            let completed = *completed;
            if let ExternalMutationFinalization::Failed(failure) = &completed.finalization {
                Err(
                    EngineError::commit_known_committed_finalize_failed(failure.to_string())
                        .to_string(),
                )
            } else {
                Ok(completed)
            }
        }
        ResolvedMetadataMaintenance::KnownUncommitted { failure, cleanup } => {
            Err(EngineError::commit_known_uncommitted(
                novarocks_catalog::connector::mutation::known_uncommitted_message(
                    failure, &cleanup,
                ),
            )
            .to_string())
        }
        ResolvedMetadataMaintenance::CommitUnknown { failure } => {
            Err(EngineError::commit_unknown(failure.to_string()).to_bracketed_user_message())
        }
        ResolvedMetadataMaintenance::ContractFailure { error, .. } => Err(error.to_string()),
    }
}

#[cfg(test)]
pub async fn execute_planned_metadata_maintenance(
    session: &mut MetadataMaintenanceSession,
) -> Result<CompletedMetadataMaintenance, String> {
    completed_projection(session.execute().await)
}

/// The original background source already formed this exact metadata
/// handle on its selected Connector metadata CPU. This constructor borrows
/// that same generation; it does not load or create another schema.
#[cfg(test)]
pub(crate) fn begin_captured_max_compactable_data_files(
    resolver: &dyn ConnectorMetadataMaintenanceResolver,
    planning: &novarocks_connector_api::connector::ConnectorControlPlanningPin,
    metadata: &novarocks_connector_api::connector::ConnectorTableMetadata,
    context: ConnectorRequestContext,
    cpu: std::sync::Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort>,
) -> Result<
    novarocks_connector_api::connector::ConnectorMaxCompactableDataFilesExecution,
    ConnectorError,
> {
    let maintenance_session =
        resolver.acquire_exact_metadata_maintenance(planning.control_runtime_id())?;
    if metadata.identity.catalog_name != maintenance_session.descriptor().catalog_name
        || metadata.table.owner() != &maintenance_session.descriptor().catalog_name
        || planning.control_runtime_id() != maintenance_session.control_runtime_id()
    {
        return Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "captured maintenance metadata belongs to another exact generation",
        ));
    }
    let request =
        ConnectorMaxCompactableDataFilesRequest::try_new(metadata.table.clone(), context)?;
    maintenance_session.begin_read_max_compactable_data_files(request, cpu)
}

pub struct MetadataMaintenanceSession {
    session: ConnectorMetadataMaintenanceSession,
    plan: ConnectorMetadataMaintenancePlan,
    context: ConnectorRequestContext,
    execution: Option<ConnectorMetadataMaintenanceExecution>,
    execution_begin_unproven: bool,
    connector_outcome: Option<Result<ConnectorMetadataMaintenanceOutcome, ConnectorError>>,
    resolved: Option<ResolvedMetadataMaintenance>,
}

impl MetadataMaintenanceSession {
    #[cfg(test)]
    pub(crate) async fn plan(
        resolver: &dyn ConnectorMetadataMaintenanceResolver,
        catalog_name: &CatalogName,
        operation_id: ConnectorMutationOperationId,
        table: ConnectorTableIdentity,
        intent: MetadataMaintenanceIntent,
        context: ConnectorRequestContext,
    ) -> Result<Self, ResolvedMetadataMaintenance> {
        let mut call = MetadataMaintenanceCall::try_new(
            resolver,
            catalog_name,
            operation_id,
            table,
            intent,
            context,
        )?;
        std::future::poll_fn(|cx| call.poll_prepared(cx)).await?;
        Ok(call.session.take().expect("prepared test session"))
    }
    async fn plan_on_session(
        session: ConnectorMetadataMaintenanceSession,
        operation_id: ConnectorMutationOperationId,
        table: ConnectorTableIdentity,
        intent: MetadataMaintenanceIntent,
        context: ConnectorRequestContext,
    ) -> Result<Self, ResolvedMetadataMaintenance> {
        let handle =
            if let MetadataMaintenanceIntent::RefreshSnapshotExpiry { handle, .. } = &intent {
                handle.clone()
            } else {
                let metadata =
                    novarocks_catalog::connector::schema_creation::load_coordinator_table_async(
                        session.metadata().as_ref(),
                        ConnectorTableRequest {
                            table: table.clone(),
                            resolution: ConnectorTableResolution::StrictBaseTable,
                            context: context.clone(),
                        },
                    )
                    .await
                    .map_err(|error| {
                        ResolvedMetadataMaintenance::KnownUncommitted {
                            failure: KnownUncommittedMetadataMaintenance::Planning(error),
                            cleanup: ExternalMutationFinalization::Complete,
                        }
                    })?;
                if metadata.identity != table {
                    return Err(contract_failure(
                        ConnectorError::new(
                            ConnectorErrorKind::InvalidRequest,
                            "connector metadata returned a different table identity",
                        ),
                        MetadataMaintenanceSendState::ConfirmedNotSent,
                    ));
                }
                metadata.table
            };
        if handle.owner() != &session.descriptor().catalog_name {
            return Err(contract_failure(
                ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "connector metadata returned a table handle for a different exact owner",
                ),
                MetadataMaintenanceSendState::ConfirmedNotSent,
            ));
        }
        let operation = intent.into_operation(handle).map_err(|error| {
            ResolvedMetadataMaintenance::KnownUncommitted {
                failure: KnownUncommittedMetadataMaintenance::Planning(error),
                cleanup: ExternalMutationFinalization::Complete,
            }
        })?;
        let plan = session
            .plan_operation(operation_id, operation, context.clone())
            .await
            .map_err(|error| ResolvedMetadataMaintenance::KnownUncommitted {
                failure: KnownUncommittedMetadataMaintenance::Planning(error),
                cleanup: ExternalMutationFinalization::Complete,
            })?;
        Ok(Self {
            session,
            plan,
            context,
            execution: None,
            execution_begin_unproven: false,
            connector_outcome: None,
            resolved: None,
        })
    }
    #[cfg(test)]
    pub fn plan_ref(&self) -> &ConnectorMetadataMaintenancePlan {
        &self.plan
    }
    pub fn retained_outcome(
        &self,
    ) -> Option<Result<ConnectorMetadataMaintenanceOutcome, ConnectorError>> {
        self.execution
            .as_ref()
            .and_then(|execution| execution.retained_result())
            .or_else(|| self.connector_outcome.clone())
    }
    /// Installs the original connector execution handle before the first wait.
    /// Re-entry resumes this exact handle; it never constructs another request.
    pub async fn execute(&mut self) -> ResolvedMetadataMaintenance {
        if let Some(resolved) = &self.resolved {
            return resolved.clone();
        }
        if self.execution_begin_unproven {
            return contract_failure(
                ConnectorError::new(
                    ConnectorErrorKind::Internal,
                    "metadata maintenance begin did not prove non-send",
                ),
                MetadataMaintenanceSendState::PossiblySent,
            );
        }
        if self.execution.is_none() {
            let request = match ConnectorMetadataMaintenanceExecuteRequest::try_new(
                self.plan.clone(),
                self.context.clone(),
            ) {
                Ok(request) => request,
                Err(error) => {
                    let failure =
                        contract_failure(error, MetadataMaintenanceSendState::ConfirmedNotSent);
                    self.resolved = Some(failure.clone());
                    return failure;
                }
            };
            // A panic after this call entered cannot prove non-send.
            // The same session retains that fact before any foreign callback.
            self.execution_begin_unproven = true;
            match self.session.begin_execute(request) {
                Ok(execution) => {
                    self.execution = Some(execution);
                    self.execution_begin_unproven = false;
                }
                Err(error) => {
                    let failure =
                        contract_failure(error, MetadataMaintenanceSendState::ConfirmedNotSent);
                    self.resolved = Some(failure.clone());
                    self.execution_begin_unproven = false;
                    return failure;
                }
            }
        }
        if self.connector_outcome.is_none() {
            let result = self
                .execution
                .as_mut()
                .expect("execution is stable")
                .wait()
                .await;
            self.connector_outcome = Some(result);
        }
        let outcome = match self
            .connector_outcome
            .as_ref()
            .expect("outcome is stable")
            .clone()
        {
            Ok(outcome) => outcome,
            Err(error) => match self
                .execution
                .as_ref()
                .and_then(|execution| execution.retained_result())
            {
                Some(Ok(outcome)) => outcome_after_frame_failure(outcome, &error),
                _ => {
                    return contract_failure(error, MetadataMaintenanceSendState::PossiblySent);
                }
            },
        };
        let resolved = project_terminal_outcome(outcome);
        self.resolved = Some(resolved.clone());
        resolved
    }
}

fn outcome_after_frame_failure(
    outcome: ConnectorMetadataMaintenanceOutcome,
    error: &ConnectorError,
) -> ConnectorMetadataMaintenanceOutcome {
    let frame_failure = ConnectorMutationFailure::new(
        ConnectorMutationFailureKind::Internal,
        format!("metadata maintenance execution frame failed: {error}"),
    );
    match outcome {
        ExternalMutationOutcome::KnownCommitted {
            cleanup,
            effect,
            receipt,
            finalization,
        } => {
            let finalization = match finalization {
                ExternalMutationFinalization::Complete => {
                    ExternalMutationFinalization::Failed(frame_failure)
                }
                ExternalMutationFinalization::Failed(failure) => {
                    ExternalMutationFinalization::Failed(ConnectorMutationFailure::new(
                        failure.kind(),
                        format!("{}; {}", failure.message(), frame_failure.message()),
                    ))
                }
            };
            ExternalMutationOutcome::KnownCommitted {
                cleanup,
                effect,
                receipt,
                finalization,
            }
        }
        other => other,
    }
}

fn project_terminal_outcome(
    outcome: ConnectorMetadataMaintenanceOutcome,
) -> ResolvedMetadataMaintenance {
    match outcome {
        ExternalMutationOutcome::KnownCommitted {
            cleanup,
            effect,
            receipt,
            finalization,
        } => {
            if let ExternalMutationFinalization::Failed(error) = &cleanup {
                tracing::warn!(%error, "committed metadata maintenance retains incomplete cleanup");
            }
            ResolvedMetadataMaintenance::KnownCommitted(Box::new(CompletedMetadataMaintenance {
                effect,
                receipt,
                finalization,
                cleanup,
            }))
        }
        ExternalMutationOutcome::KnownUncommitted { failure, cleanup } => {
            ResolvedMetadataMaintenance::KnownUncommitted {
                failure: KnownUncommittedMetadataMaintenance::Connector(failure),
                cleanup,
            }
        }
        ExternalMutationOutcome::CommitUnknown { failure, .. } => {
            ResolvedMetadataMaintenance::CommitUnknown { failure }
        }
    }
}

fn contract_failure(
    error: ConnectorError,
    send_state: MetadataMaintenanceSendState,
) -> ResolvedMetadataMaintenance {
    ResolvedMetadataMaintenance::ContractFailure { error, send_state }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use arrow::datatypes::Schema;
    use bytes::Bytes;
    use novarocks_connector_api::connector::{
        ConnectorListTablesRequest, ConnectorMaxCompactableDataFiles, ConnectorMetadata,
        ConnectorMetadataMaintenance, ConnectorMetadataMaintenancePlanSummary,
        ConnectorMetadataMaintenancePlanningRequest, ConnectorMetadataMaintenanceReceiptSummary,
        ConnectorNamespaceRequest, ConnectorTableMetadata, ExternalMutationEvidence,
    };
    use novarocks_connector_types::{
        CatalogConnectorBinding, ConnectorControlRuntimeId, ConnectorName,
        ConnectorTablePlanningFacts, LocalConnectorBindingEpoch, LocalConnectorBindingKey,
    };

    use super::*;

    fn empty_table_metadata(
        header: novarocks_connector_api::connector::ConnectorTableMetadataHeader,
        creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<
            '_,
        >,
    ) -> Result<
        ConnectorTableMetadata,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        // This fixture explicitly declares a zero-column table.
        let schema = creation.arc(Schema::empty())?;
        let storage = creation.storage();
        let execution = {
            let (request, work) = creation.observers();
            novarocks_connector_types::ConnectorReadExecutionSchema::try_new_observed(
                schema.clone(),
                Vec::new().into_boxed_slice(),
                storage,
                |layout| {
                    request(layout)
                        .map_err(novarocks_connector_types::PureConnectorCompileError::Control)
                },
                |units| {
                    work(units)
                        .map_err(novarocks_connector_types::PureConnectorCompileError::Control)
                },
            )?
        };
        ConnectorTableMetadata::try_new_typed(header, schema, execution, creation)
    }

    #[derive(Clone, Copy)]
    enum Mode {
        Committed,
        CommittedCleanupFailed,
        UnknownStaysUnknown,
        PlanningFailure,
        Pending,
        BeginPanic,
    }

    struct FakeConnector {
        descriptor: CatalogConnectorBinding,
        key: LocalConnectorBindingKey,
        mode: Mode,
        metadata_calls: AtomicUsize,
        plan_calls: AtomicUsize,
        execute_calls: AtomicUsize,
        events: Arc<Mutex<Vec<&'static str>>>,
        execution_ready: Arc<std::sync::atomic::AtomicBool>,
    }

    impl FakeConnector {
        fn new(mode: Mode) -> Arc<Self> {
            let catalog_name = CatalogName::parse("catalog.maintenance").unwrap();
            Arc::new(Self {
                descriptor: CatalogConnectorBinding {
                    connector_name: ConnectorName::parse("fake-maintenance").unwrap(),
                    catalog_name: catalog_name.clone(),
                },
                key: LocalConnectorBindingKey {
                    catalog_name,
                    incarnation: LocalConnectorBindingEpoch::from_bytes([5; 16]),
                },
                mode,
                metadata_calls: AtomicUsize::new(0),
                plan_calls: AtomicUsize::new(0),
                execute_calls: AtomicUsize::new(0),
                events: Arc::new(Mutex::new(Vec::new())),
                execution_ready: Arc::new(std::sync::atomic::AtomicBool::new(!matches!(
                    mode,
                    Mode::Pending
                ))),
            })
        }

        fn receipt(
            &self,
            plan: &ConnectorMetadataMaintenancePlan,
        ) -> ConnectorMetadataMaintenanceReceipt {
            ConnectorMetadataMaintenanceReceipt::try_new(
                self.descriptor.clone(),
                self.key.incarnation,
                plan.operation_id(),
                plan.operation_kind(),
                plan.request_digest(),
                plan.plan_digest(),
                plan.intent_digest(),
                ConnectorMetadataMaintenanceReceiptSummary::default(),
                Bytes::new(),
            )
            .unwrap()
        }

        fn evidence(&self, plan: &ConnectorMetadataMaintenancePlan) -> ExternalMutationEvidence {
            ExternalMutationEvidence::try_new(
                1,
                self.descriptor.clone(),
                self.key.incarnation,
                plan.operation_id(),
                plan.operation_kind(),
                Bytes::from_static(b"evidence"),
            )
            .unwrap()
        }
    }

    impl FakeConnector {
        fn create_test_table(
            &self,
            request: ConnectorTableRequest,
            creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<'_>,
        ) -> Result<
            ConnectorTableMetadata,
            novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
        > {
            empty_table_metadata(
                novarocks_connector_api::connector::ConnectorTableMetadataHeader {
                    identity: request.table,
                    planning_facts: ConnectorTablePlanningFacts::empty(),
                    definition_facts:
                        novarocks_connector_types::ConnectorTableDefinitionFacts::empty(),
                    version: None,
                    statistics_data_version: None,
                    table: ConnectorTableHandle::try_new(
                        self.descriptor.catalog_name.clone(),
                        Bytes::from_static(b"table"),
                    )?,
                },
                creation,
            )
        }
    }

    impl ConnectorMetadata for FakeConnector {
        fn catalog_name(&self) -> &CatalogName {
            &self.descriptor.catalog_name
        }
        fn namespace_exists(&self, _: ConnectorNamespaceRequest) -> Result<bool, ConnectorError> {
            unreachable!()
        }
        fn table_exists(&self, _: ConnectorTableRequest) -> Result<bool, ConnectorError> {
            unreachable!()
        }
        fn list_tables(
            &self,
            _: ConnectorListTablesRequest,
        ) -> Result<Vec<ConnectorTableIdentity>, ConnectorError> {
            unreachable!()
        }
        fn prepare_table(
            &self,
            request: ConnectorTableRequest,
        ) -> novarocks_connector_api::connector::ConnectorTablePreparationFuture<'_> {
            Box::pin(async move {
                self.metadata_calls.fetch_add(1, Ordering::SeqCst);
                Ok(
                    novarocks_connector_api::connector::ConnectorTablePreparation::new(
                        self.descriptor.catalog_name.clone(),
                        request,
                    ),
                )
            })
        }
        fn create_prepared_table(
            &self,
            prepared: novarocks_connector_api::connector::ConnectorTablePreparation,
            creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<'_>,
        ) -> Result<
            ConnectorTableMetadata,
            novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
        > {
            let request: ConnectorTableRequest =
                prepared.into_facts(&self.descriptor.catalog_name)?;
            self.create_test_table(request, creation)
        }
        fn load_table(
            &self,
            request: ConnectorTableRequest,
            creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<'_>,
        ) -> Result<
            novarocks_connector_api::connector::ConnectorTableMetadata,
            novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
        > {
            self.metadata_calls.fetch_add(1, Ordering::SeqCst);
            self.create_test_table(request, creation)
        }
    }

    impl FakeConnector {
        fn test_outcome(
            &self,
            request: ConnectorMetadataMaintenanceExecuteRequest,
        ) -> Result<ConnectorMetadataMaintenanceOutcome, ConnectorError> {
            self.execute_calls.fetch_add(1, Ordering::SeqCst);
            if matches!(self.mode, Mode::UnknownStaysUnknown) {
                return Ok(ExternalMutationOutcome::CommitUnknown {
                    failure: ConnectorMutationFailure::new(
                        ConnectorMutationFailureKind::Unavailable,
                        "response lost",
                    ),
                    evidence: self.evidence(&request.plan),
                });
            }
            self.events.lock().unwrap().push("connector");
            Ok(ExternalMutationOutcome::KnownCommitted {
                cleanup: if matches!(self.mode, Mode::CommittedCleanupFailed) {
                    ExternalMutationFinalization::Failed(ConnectorMutationFailure::new(
                        ConnectorMutationFailureKind::Unavailable,
                        "retired objects remain",
                    ))
                } else {
                    ExternalMutationFinalization::Complete
                },
                effect: ExternalMutationEffect::Applied,
                receipt: self.receipt(&request.plan),
                finalization: ExternalMutationFinalization::Complete,
            })
        }
    }
    impl ConnectorMetadataMaintenance for FakeConnector {
        fn descriptor(&self) -> &CatalogConnectorBinding {
            &self.descriptor
        }
        fn binding_key(&self) -> &LocalConnectorBindingKey {
            &self.key
        }
        fn plan_maintenance(
            &self,
            request: ConnectorMetadataMaintenancePlanningRequest,
        ) -> novarocks_connector_api::connector::ConnectorMetadataMaintenanceFuture<
            '_,
            ConnectorMetadataMaintenancePlan,
        > {
            Box::pin(async move {
                self.plan_calls.fetch_add(1, Ordering::SeqCst);
                if matches!(self.mode, Mode::PlanningFailure) {
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::InvalidRequest,
                        "planning rejected",
                    ));
                }
                ConnectorMetadataMaintenancePlan::try_new(
                    &request,
                    [3; 32],
                    ConnectorMetadataMaintenancePlanSummary::new(1, 2, 3, 4, 5),
                    Bytes::from_static(b"plan"),
                )
            })
        }
        fn begin_execute(
            &self,
            request: ConnectorMetadataMaintenanceExecuteRequest,
        ) -> Result<ConnectorMetadataMaintenanceExecution, ConnectorError> {
            if matches!(self.mode, Mode::BeginPanic) {
                self.execute_calls.fetch_add(1, Ordering::SeqCst);
                std::panic::panic_any(71_u32);
            }
            Ok(ConnectorMetadataMaintenanceExecution::from_source(
                Arc::new(GatedExecution {
                    ready: self.execution_ready.clone(),
                    result: self.test_outcome(request),
                }),
            ))
        }
    }

    struct GatedExecution {
        ready: Arc<std::sync::atomic::AtomicBool>,
        result: Result<ConnectorMetadataMaintenanceOutcome, ConnectorError>,
    }
    impl novarocks_connector_api::connector::ConnectorMetadataMaintenanceExecutionSource
        for GatedExecution
    {
        fn cleanup_responsibility(
            &self,
        ) -> novarocks_connector_api::connector::ConnectorMetadataCleanupResponsibility {
            use novarocks_connector_api::connector::ConnectorMetadataCleanupResponsibility as R;
            if !self.ready.load(Ordering::SeqCst) {
                return R::Retained;
            }
            R::Disposed
        }
        fn poll_result(
            &self,
            _: &mut Context<'_>,
        ) -> Poll<Result<ConnectorMetadataMaintenanceOutcome, ConnectorError>> {
            if self.ready.load(Ordering::SeqCst) {
                Poll::Ready(self.result.clone())
            } else {
                Poll::Pending
            }
        }
        fn retained_result(
            &self,
        ) -> Option<Result<ConnectorMetadataMaintenanceOutcome, ConnectorError>> {
            self.ready
                .load(Ordering::SeqCst)
                .then(|| self.result.clone())
        }
    }
    // Test-stack wrappers preserve the original behavior oracles. Production
    // callers must supply their stable named Call/Observation fields instead.
    async fn execute_metadata_maintenance(
        resolver: &dyn ConnectorMetadataMaintenanceResolver,

        selected_catalog_name: &CatalogName,
        operation: ConnectorMutationOperationId,
        table: ConnectorTableIdentity,
        intent: MetadataMaintenanceIntent,
        context: ConnectorRequestContext,
    ) -> Result<CompletedMetadataMaintenance, String> {
        let mut call = MetadataMaintenanceCall::try_new(
            resolver,
            selected_catalog_name,
            operation,
            table,
            intent,
            context,
        )
        .map_err(|failure| format!("{failure:?}"))?;
        super::execute_metadata_maintenance(&mut call).await
    }
    async fn resolve_metadata_maintenance(
        resolver: &dyn ConnectorMetadataMaintenanceResolver,

        selected_catalog_name: &CatalogName,
        operation: ConnectorMutationOperationId,
        table: ConnectorTableIdentity,
        intent: MetadataMaintenanceIntent,
        context: ConnectorRequestContext,
    ) -> ResolvedMetadataMaintenance {
        let mut call = match MetadataMaintenanceCall::try_new(
            resolver,
            selected_catalog_name,
            operation,
            table,
            intent,
            context,
        ) {
            Ok(call) => call,
            Err(failure) => return failure,
        };
        super::resolve_metadata_maintenance(&mut call).await
    }
    struct Resolver {
        connector: Arc<FakeConnector>,
        releases: Arc<AtomicUsize>,
    }
    impl Resolver {
        fn new(connector: Arc<FakeConnector>) -> Self {
            Self {
                connector,
                releases: Arc::new(AtomicUsize::new(0)),
            }
        }
        fn maintenance_session(
            &self,
        ) -> Result<ConnectorMetadataMaintenanceSession, ConnectorError> {
            let releases = self.releases.clone();
            ConnectorMetadataMaintenanceSession::new(
                self.connector.descriptor.clone(),
                ConnectorControlRuntimeId::from_bytes([8; 16]),
                self.connector.key.incarnation,
                self.connector.clone(),
                self.connector.clone(),
                move || {
                    releases.fetch_add(1, Ordering::SeqCst);
                },
            )
        }
    }
    impl ConnectorMetadataMaintenanceResolver for Resolver {
        fn acquire_current_metadata_maintenance(
            &self,
            _: &CatalogName,
        ) -> Result<ConnectorMetadataMaintenanceSession, ConnectorError> {
            self.maintenance_session()
        }
        fn acquire_exact_metadata_maintenance(
            &self,
            control_runtime_id: ConnectorControlRuntimeId,
        ) -> Result<ConnectorMetadataMaintenanceSession, ConnectorError> {
            if control_runtime_id == ConnectorControlRuntimeId::from_bytes([8; 16]) {
                self.maintenance_session()
            } else {
                Err(ConnectorError::new(
                    ConnectorErrorKind::NotFound,
                    "generation retired",
                ))
            }
        }
    }

    fn context() -> ConnectorRequestContext {
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(10),
            novarocks_resource_api::stop::StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
    }
    fn table(catalog_name: &CatalogName) -> ConnectorTableIdentity {
        ConnectorTableIdentity {
            catalog_name: catalog_name.clone(),
            namespace: Arc::from("db"),
            table: Arc::from("orders"),
        }
    }

    #[tokio::test]
    async fn exact_lease_plans_executes_once_and_retains_connector_finalization() {
        let connector = FakeConnector::new(Mode::Committed);
        let resolver = Resolver::new(connector.clone());

        let mut session = MetadataMaintenanceSession::plan(
            &resolver,
            &connector.descriptor.catalog_name,
            ConnectorMutationOperationId::from_bytes([9; 16]),
            table(&connector.descriptor.catalog_name),
            MetadataMaintenanceIntent::TrinoOptimizeManifests { mv_target: None },
            context(),
        )
        .await
        .unwrap();
        assert_eq!(
            session.plan_ref().operation_kind(),
            "rewrite-metadata-layout"
        );
        assert_eq!(resolver.releases.load(Ordering::SeqCst), 0);
        assert!(matches!(
            session.execute().await,
            ResolvedMetadataMaintenance::KnownCommitted(_)
        ));
        assert_eq!(connector.metadata_calls.load(Ordering::SeqCst), 1);
        assert_eq!(connector.plan_calls.load(Ordering::SeqCst), 1);
        assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 1);
        drop(session);
        assert_eq!(resolver.releases.load(Ordering::SeqCst), 1);
        assert_eq!(connector.events.lock().unwrap().as_slice(), ["connector"]);
    }

    #[tokio::test]
    async fn manual_execute_must_match_the_original_call_before_any_io() {
        use crate::execution::iceberg::execute_action_with_ports;
        use crate::{MaintenanceActionRequest, MaintenanceTarget};
        let connector = FakeConnector::new(Mode::Committed);
        let resolver = Resolver::new(connector.clone());
        let target = table(&connector.descriptor.catalog_name);
        let request = |cutoff| MaintenanceActionRequest::ExpireSnapshots {
            target: MaintenanceTarget {
                catalog: target.catalog_name.as_str().to_owned(),
                namespace: target.namespace.to_string(),
                table: target.table.to_string(),
            },
            older_than_ms: Some(cutoff),
            retain_last: Some(1),
        };
        let mut pending = None;
        let missing = execute_action_with_ports(&mut pending, request(42))
            .await
            .unwrap_err();
        assert_eq!(
            missing.effect,
            Some(novarocks_coordination_types::ExecutionEffect::None)
        );
        let exact = resolver
            .acquire_exact_metadata_maintenance(ConnectorControlRuntimeId::from_bytes([8; 16]))
            .unwrap();
        pending = Some(
            MetadataMaintenanceCall::try_new_on_session(
                exact,
                ConnectorMutationOperationId::from_bytes([9; 16]),
                target.clone(),
                MetadataMaintenanceIntent::TrinoExpireSnapshots {
                    mv_target: None,
                    older_than_ms: 42,
                    retain_last: Some(1),
                    inputs: novarocks_connector_api::connector::ConnectorExpireSnapshotsExecute {
                        retention: novarocks_connector_types::ConnectorMaintenanceRetention {
                            requested:
                                novarocks_connector_types::ConnectorMaintenanceDuration::SEVEN_DAYS,
                            session_minimum: None,
                        },
                        clean_expired_metadata: false,
                    },
                },
                context(),
            )
            .unwrap(),
        );
        let changed = execute_action_with_ports(&mut pending, request(43))
            .await
            .unwrap_err();
        assert_eq!(
            changed.effect,
            Some(novarocks_coordination_types::ExecutionEffect::None)
        );
        assert!(pending.is_some());
        assert_eq!(connector.metadata_calls.load(Ordering::SeqCst), 0);
        assert_eq!(connector.plan_calls.load(Ordering::SeqCst), 0);
        assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn original_call_consumes_the_exact_maintenance_session() {
        let connector = FakeConnector::new(Mode::Committed);
        let resolver = Resolver::new(connector.clone());

        let exact = resolver
            .acquire_exact_metadata_maintenance(ConnectorControlRuntimeId::from_bytes([8; 16]))
            .unwrap();
        let target = table(&connector.descriptor.catalog_name);
        let operation = ConnectorMutationOperationId::from_bytes([9; 16]);
        let intent = MetadataMaintenanceIntent::TrinoOptimizeManifests { mv_target: None };
        let mut call = MetadataMaintenanceCall::try_new_on_session(
            exact,
            operation,
            target.clone(),
            intent.clone(),
            context(),
        )
        .unwrap();
        assert!(call.matches(&target.catalog_name, operation, &target, &intent));
        assert_eq!(connector.metadata_calls.load(Ordering::SeqCst), 0);
        assert!(matches!(
            super::resolve_metadata_maintenance(&mut call).await,
            ResolvedMetadataMaintenance::KnownCommitted(_)
        ));
        assert_eq!(connector.plan_calls.load(Ordering::SeqCst), 1);
        assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 1);
        assert_eq!(resolver.releases.load(Ordering::SeqCst), 0);
        drop(call);
        assert_eq!(resolver.releases.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn refresh_expiry_uses_the_bound_handle_without_a_trino_lookup() {
        use novarocks_connector_api::connector::{
            ConnectorMvMaintenanceTarget, ConnectorMvStorageRole,
        };
        let connector = FakeConnector::new(Mode::Committed);
        let resolver = Resolver::new(connector.clone());
        let session = resolver.maintenance_session().unwrap();
        let table = table(&connector.descriptor.catalog_name);
        let handle = ConnectorTableHandle::try_new(
            table.catalog_name.clone(),
            Bytes::from_static(b"original-state-handle"),
        )
        .unwrap();
        let target = ConnectorMvMaintenanceTarget {
            role: ConnectorMvStorageRole::AggregateState,
            object: novarocks_connector_types::ConnectorTableObjectId::try_new(Bytes::from_static(
                b"original-object",
            ))
            .unwrap(),
        };
        let intent = MetadataMaintenanceIntent::RefreshSnapshotExpiry {
            handle: handle.clone(),
            target: target.clone(),
            older_than_ms: 0,
            max_snapshots_to_expire: 12,
        };
        let expected =
            ConnectorMetadataMaintenanceOperation::refresh_snapshot_expiry(handle, target, 0, 12)
                .unwrap();
        let id = ConnectorMutationOperationId::from_bytes([6; 16]);
        let digest = ConnectorMetadataMaintenancePlanningRequest::try_new(
            id,
            connector.key.clone(),
            expected,
            context(),
        )
        .unwrap()
        .request_digest();
        let mut call =
            MetadataMaintenanceCall::try_new_on_session(session, id, table, intent, context())
                .unwrap();
        assert!(call.trino_execute().is_none());
        assert!(!call.is_trino_expiry());
        let ResolvedMetadataMaintenance::KnownCommitted(done) = call.resolve().await else {
            panic!("refresh expiry did not complete")
        };
        assert_eq!(done.receipt.operation_id(), id);
        assert_eq!(done.receipt.request_digest(), digest);
        assert_eq!(done.effect, ExternalMutationEffect::Applied);
        assert_eq!(connector.metadata_calls.load(Ordering::SeqCst), 0);
        assert_eq!(connector.plan_calls.load(Ordering::SeqCst), 1);
        assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn unknown_execute_is_not_reexecuted() {
        let connector = FakeConnector::new(Mode::UnknownStaysUnknown);
        let resolver = Resolver::new(connector.clone());

        let mut session = MetadataMaintenanceSession::plan(
            &resolver,
            &connector.descriptor.catalog_name,
            ConnectorMutationOperationId::from_bytes([7; 16]),
            table(&connector.descriptor.catalog_name),
            MetadataMaintenanceIntent::TrinoOptimizeManifests { mv_target: None },
            context(),
        )
        .await
        .unwrap();
        assert!(matches!(
            session.execute().await,
            ResolvedMetadataMaintenance::CommitUnknown { .. }
        ));
        assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 1);
        assert_eq!(connector.metadata_calls.load(Ordering::SeqCst), 1);
        assert_eq!(connector.plan_calls.load(Ordering::SeqCst), 1);
        assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn unknown_maintenance_strings_preserve_the_canonical_outcome_without_reexecution() {
        for planned in [false, true] {
            let connector = FakeConnector::new(Mode::UnknownStaysUnknown);
            let resolver = Resolver::new(connector.clone());

            let operation = novarocks_connector_types::testkit::connector_mutation_operation_id();
            let outcome = if planned {
                let mut session = MetadataMaintenanceSession::plan(
                    &resolver,
                    &connector.descriptor.catalog_name,
                    operation,
                    table(&connector.descriptor.catalog_name),
                    MetadataMaintenanceIntent::TrinoOptimizeManifests { mv_target: None },
                    context(),
                )
                .await
                .unwrap();
                execute_planned_metadata_maintenance(&mut session).await
            } else {
                execute_metadata_maintenance(
                    &resolver,
                    &connector.descriptor.catalog_name,
                    operation,
                    table(&connector.descriptor.catalog_name),
                    MetadataMaintenanceIntent::TrinoOptimizeManifests { mv_target: None },
                    context(),
                )
                .await
            };
            assert_eq!(
                outcome.unwrap_err(),
                "[CommitUnknown] Unavailable: response lost"
            );
            assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 1);
            assert_eq!(connector.metadata_calls.load(Ordering::SeqCst), 1);
            assert_eq!(connector.plan_calls.load(Ordering::SeqCst), 1);
            assert_eq!(resolver.releases.load(Ordering::SeqCst), 1);
            assert!(connector.events.lock().unwrap().is_empty());
        }
    }

    /// A connector that only answers the read-only observation. Everything a
    /// mutation would need stays unreachable, which is exactly the point: the
    /// observation must not travel the operation path.
    struct ObservingConnector {
        inner: Arc<FakeConnector>,
        observation: Option<u64>,
    }

    impl ConnectorMetadata for ObservingConnector {
        fn catalog_name(&self) -> &CatalogName {
            self.inner.catalog_name()
        }
        fn namespace_exists(&self, _: ConnectorNamespaceRequest) -> Result<bool, ConnectorError> {
            unreachable!()
        }
        fn table_exists(&self, _: ConnectorTableRequest) -> Result<bool, ConnectorError> {
            unreachable!()
        }
        fn list_tables(
            &self,
            _: ConnectorListTablesRequest,
        ) -> Result<Vec<ConnectorTableIdentity>, ConnectorError> {
            unreachable!()
        }
        fn prepare_table(
            &self,
            request: ConnectorTableRequest,
        ) -> novarocks_connector_api::connector::ConnectorTablePreparationFuture<'_> {
            assert_eq!(
                request.resolution,
                ConnectorTableResolution::StrictBaseTable
            );
            self.inner.prepare_table(request)
        }
        fn create_prepared_table(
            &self,
            prepared: novarocks_connector_api::connector::ConnectorTablePreparation,
            creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<'_>,
        ) -> Result<
            ConnectorTableMetadata,
            novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
        > {
            self.inner.create_prepared_table(prepared, creation)
        }
        fn load_table(
            &self,
            request: ConnectorTableRequest,
            creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<'_>,
        ) -> Result<
            ConnectorTableMetadata,
            novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
        > {
            assert_eq!(
                request.resolution,
                ConnectorTableResolution::StrictBaseTable
            );
            self.inner.load_table(request, creation)
        }
    }

    impl ConnectorMetadataMaintenance for ObservingConnector {
        fn descriptor(&self) -> &CatalogConnectorBinding {
            &self.inner.descriptor
        }
        fn binding_key(&self) -> &LocalConnectorBindingKey {
            &self.inner.key
        }
        fn plan_maintenance(
            &self,
            _: ConnectorMetadataMaintenancePlanningRequest,
        ) -> novarocks_connector_api::connector::ConnectorMetadataMaintenanceFuture<
            '_,
            ConnectorMetadataMaintenancePlan,
        > {
            Box::pin(async move { unreachable!("observation must not plan") })
        }
        fn begin_execute(
            &self,
            _: ConnectorMetadataMaintenanceExecuteRequest,
        ) -> Result<ConnectorMetadataMaintenanceExecution, ConnectorError> {
            unreachable!("observation must not execute")
        }
        fn begin_read_max_compactable_data_files(
            &self,
            request: ConnectorMaxCompactableDataFilesRequest,
            _cpu: Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort>,
        ) -> Result<
            novarocks_connector_api::connector::ConnectorMaxCompactableDataFilesExecution,
            ConnectorError,
        > {
            assert_eq!(request.table.owner(), &self.inner.descriptor.catalog_name);
            Ok(
                novarocks_connector_api::connector::ConnectorMaxCompactableDataFilesExecution::from_source(
                    Arc::new(FiniteObservationSource {
                        _request: request,
                        value: self.observation,
                    }),
                ),
            )
        }
    }

    // This finite Connector fixture starts no Work, CPU input or foreign future.
    // Its close means no work existed; it does not model a production footer.
    struct FiniteObservationSource {
        _request: ConnectorMaxCompactableDataFilesRequest,
        value: Option<u64>,
    }
    impl novarocks_connector_api::connector::ConnectorMaxCompactableDataFilesSource
        for FiniteObservationSource
    {
        fn poll_result(
            &self,
            _: &mut Context<'_>,
        ) -> Poll<Result<ConnectorMaxCompactableDataFiles, ConnectorError>> {
            Poll::Ready(Ok(ConnectorMaxCompactableDataFiles::new(self.value)))
        }
        fn poll_closed(&self, _: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
            Poll::Ready(Ok(()))
        }
        fn local_failure(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
            None
        }
    }

    // Neither the finite value Source nor the default refusal creates CPU work.
    // Any send or exit observation through this port is a fixture error.
    struct UnusedObservationCpu;
    impl novarocks_connector_api::connector::ConnectorMetadataCpuPort for UnusedObservationCpu {
        fn submit_metadata_in(
            &self,
            _: &mut Option<novarocks_connector_api::connector::ConnectorMetadataCpuInput>,
        ) -> Result<(), ConnectorError> {
            panic!("the observation fixture starts no CPU work")
        }
        fn poll_finished(&self, _: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
            panic!("the observation fixture has no CPU input")
        }
        fn poll_closed(&self, _: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
            panic!("the observation fixture claims no CPU exit")
        }
        fn local_failure(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
            panic!("the observation fixture has no CPU source")
        }
    }

    struct ObservingResolver {
        planning: novarocks_connector_api::connector::ConnectorControlPlanningPin,
        connector: Arc<dyn ConnectorMetadataMaintenance>,
    }
    impl ObservingResolver {
        fn new(
            metadata: Arc<dyn ConnectorMetadata>,
            connector: Arc<dyn ConnectorMetadataMaintenance>,
        ) -> Self {
            use novarocks_connector_api::connector::ConnectorControlResolver;
            let descriptor = connector.descriptor().clone();
            // The existing catalog fixture supplies unused planning/distribution
            // facets. Metadata capture uses this observation Connector itself.
            let unused = novarocks_catalog::test_support::test_control_binding_for(
                descriptor.catalog_name.clone(),
                5,
            );
            let binding = novarocks_connector_api::connector::ConnectorControlBinding::try_new(
                descriptor.clone(),
                connector.binding_key().incarnation,
                novarocks_connector_types::testkit::connector_control_runtime_id(),
                metadata,
                unused.planning().clone(),
                unused.execution_distribution().clone(),
                None,
            )
            .expect("observation control binding");
            let controls = novarocks_catalog::ConnectorControlHost::new();
            novarocks_catalog::test_support::register_binding(&controls, binding)
                .expect("register observation binding");
            let planning = controls
                .acquire_current(&descriptor.catalog_name)
                .expect("current observation generation");
            Self {
                planning,
                connector,
            }
        }
        fn maintenance_session(
            &self,
        ) -> Result<ConnectorMetadataMaintenanceSession, ConnectorError> {
            ConnectorMetadataMaintenanceSession::new(
                self.connector.descriptor().clone(),
                self.planning.control_runtime_id(),
                self.connector.binding_key().incarnation,
                self.planning.binding().metadata().clone(),
                self.connector.clone(),
                || {},
            )
        }
    }
    impl ConnectorMetadataMaintenanceResolver for ObservingResolver {
        fn acquire_current_metadata_maintenance(
            &self,
            selected_catalog_name: &CatalogName,
        ) -> Result<ConnectorMetadataMaintenanceSession, ConnectorError> {
            if selected_catalog_name != &self.connector.descriptor().catalog_name {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::NotFound,
                    "observation generation not registered",
                ));
            }
            self.maintenance_session()
        }
        fn acquire_exact_metadata_maintenance(
            &self,
            runtime: ConnectorControlRuntimeId,
        ) -> Result<ConnectorMetadataMaintenanceSession, ConnectorError> {
            if runtime != self.planning.control_runtime_id() {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::NotFound,
                    "observation generation retired",
                ));
            }
            self.maintenance_session()
        }
    }

    #[tokio::test]
    async fn observation_reads_the_connector_scalar_without_planning() {
        let inner = FakeConnector::new(Mode::Committed);
        let catalog_name = inner.descriptor.catalog_name.clone();
        let connector = Arc::new(ObservingConnector {
            inner: inner.clone(),
            observation: Some(7),
        });
        let resolver = ObservingResolver::new(connector.clone(), connector);
        let context = context();
        let metadata = novarocks_catalog::connector::schema_creation::load_coordinator_table_async(
            resolver.planning.binding().metadata().as_ref(),
            ConnectorTableRequest {
                table: table(&catalog_name),
                resolution: ConnectorTableResolution::StrictBaseTable,
                context: context.clone(),
            },
        )
        .await
        .expect("captured observation metadata");
        let mut observation = begin_captured_max_compactable_data_files(
            &resolver,
            &resolver.planning,
            &metadata,
            context,
            Arc::new(UnusedObservationCpu),
        )
        .expect("observation source");
        let observed = std::future::poll_fn(|cx| observation.poll_result(cx))
            .await
            .expect("observation")
            .value();
        std::future::poll_fn(|cx| observation.poll_closed(cx))
            .await
            .expect("finite observation closed");

        assert_eq!(observed, Some(7));
        assert_eq!(inner.metadata_calls.load(Ordering::SeqCst), 1);
        assert_eq!(inner.plan_calls.load(Ordering::SeqCst), 0);
        assert_eq!(inner.execute_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn observation_is_unsupported_when_the_connector_does_not_implement_it() {
        let connector = FakeConnector::new(Mode::Committed);
        let resolver = ObservingResolver::new(connector.clone(), connector.clone());
        let context = context();
        let metadata = novarocks_catalog::connector::schema_creation::load_coordinator_table_async(
            resolver.planning.binding().metadata().as_ref(),
            ConnectorTableRequest {
                table: table(&connector.descriptor.catalog_name),
                resolution: ConnectorTableResolution::StrictBaseTable,
                context: context.clone(),
            },
        )
        .await
        .expect("captured observation metadata");
        let error = begin_captured_max_compactable_data_files(
            &resolver,
            &resolver.planning,
            &metadata,
            context,
            Arc::new(UnusedObservationCpu),
        )
        .err()
        .expect("default observation must fail closed");

        assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
        assert_eq!(connector.metadata_calls.load(Ordering::SeqCst), 1);
        assert_eq!(connector.plan_calls.load(Ordering::SeqCst), 0);
        assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn observation_rejects_a_table_from_another_instance() {
        let connector = FakeConnector::new(Mode::Committed);
        let resolver = ObservingResolver::new(connector.clone(), connector.clone());
        let foreign = CatalogName::parse("catalog.other").unwrap();
        let context = context();
        // Author the same foreign identity without metadata I/O, then use the
        // real captured-helper owner gate before asking the Connector for a Source.
        let metadata = novarocks_catalog::connector::schema_creation::with_schema_creation(
            &context,
            |creation| {
                connector.create_test_table(
                    ConnectorTableRequest {
                        table: table(&foreign),
                        resolution: ConnectorTableResolution::StrictBaseTable,
                        context: context.clone(),
                    },
                    creation,
                )
            },
        )
        .expect("foreign metadata fixture");
        let error = begin_captured_max_compactable_data_files(
            &resolver,
            &resolver.planning,
            &metadata,
            context,
            Arc::new(UnusedObservationCpu),
        )
        .err()
        .expect("foreign catalog must fail closed");

        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
        assert_eq!(connector.metadata_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn cleanup_failure_is_retained_with_connector_finalization() {
        let connector = FakeConnector::new(Mode::CommittedCleanupFailed);
        let resolver = Resolver::new(connector.clone());

        let ResolvedMetadataMaintenance::KnownCommitted(completed) = resolve_metadata_maintenance(
            &resolver,
            &connector.descriptor.catalog_name,
            novarocks_connector_types::testkit::connector_mutation_operation_id(),
            table(&connector.descriptor.catalog_name),
            MetadataMaintenanceIntent::TrinoExpireSnapshots {
                mv_target: None,
                older_than_ms: i64::MAX,
                retain_last: Some(1),
                inputs: novarocks_connector_api::connector::ConnectorExpireSnapshotsExecute {
                    retention: novarocks_connector_types::ConnectorMaintenanceRetention {
                        requested:
                            novarocks_connector_types::ConnectorMaintenanceDuration::SEVEN_DAYS,
                        session_minimum: None,
                    },
                    clean_expired_metadata: false,
                },
            },
            context(),
        )
        .await
        else {
            panic!("publication is known committed")
        };
        assert_eq!(
            completed.finalization,
            ExternalMutationFinalization::Complete
        );
        assert!(
            matches!(completed.cleanup, ExternalMutationFinalization::Failed(ref error) if error.message() == "retired objects remain")
        );
        assert_eq!(*connector.events.lock().unwrap(), vec!["connector"]);
        assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn exited_original_releases_failed_and_unknown_calls_without_reexecution() {
        use novarocks_connector_api::connector::ConnectorMetadataCleanupResponsibility as R;
        for (mode, expected, calls) in [
            (Mode::Committed, R::Disposed, 1),
            (Mode::CommittedCleanupFailed, R::Disposed, 1),
            (Mode::UnknownStaysUnknown, R::Disposed, 1),
            (Mode::PlanningFailure, R::Disposed, 0),
        ] {
            let connector = FakeConnector::new(mode);
            let resolver = Resolver::new(connector.clone());

            let mut call = MetadataMaintenanceCall::try_new(
                &resolver,
                &connector.descriptor.catalog_name,
                novarocks_connector_types::testkit::connector_mutation_operation_id(),
                table(&connector.descriptor.catalog_name),
                MetadataMaintenanceIntent::TrinoExpireSnapshots {
                    mv_target: None,
                    older_than_ms: i64::MAX,
                    retain_last: Some(1),
                    inputs: novarocks_connector_api::connector::ConnectorExpireSnapshotsExecute {
                        retention: novarocks_connector_types::ConnectorMaintenanceRetention {
                            requested:
                                novarocks_connector_types::ConnectorMaintenanceDuration::SEVEN_DAYS,
                            session_minimum: None,
                        },
                        clean_expired_metadata: false,
                    },
                },
                context(),
            )
            .unwrap_or_else(|_| panic!("original Call construction"));
            assert_eq!(call.cleanup_responsibility(), R::Retained);
            call.resolve().await;
            for _ in 0..3 {
                assert_eq!(call.cleanup_responsibility(), expected);
            }
            crate::execution::command::check_cleanup_disposition(call, expected == R::Retained);
            assert_eq!(connector.execute_calls.load(Ordering::SeqCst), calls);
        }
    }

    #[tokio::test]
    async fn planning_failure_is_known_uncommitted_without_send() {
        let connector = FakeConnector::new(Mode::PlanningFailure);
        let resolver = Resolver::new(connector.clone());

        assert!(matches!(
            resolve_metadata_maintenance(
                &resolver,
                &connector.descriptor.catalog_name,
                ConnectorMutationOperationId::from_bytes([6; 16]),
                table(&connector.descriptor.catalog_name),
                MetadataMaintenanceIntent::TrinoExpireSnapshots {
                    mv_target: None,
                    older_than_ms: i64::MAX,
                    retain_last: Some(1),
                    inputs: novarocks_connector_api::connector::ConnectorExpireSnapshotsExecute {
                        retention: novarocks_connector_types::ConnectorMaintenanceRetention {
                            requested:
                                novarocks_connector_types::ConnectorMaintenanceDuration::SEVEN_DAYS,
                            session_minimum: None
                        },
                        clean_expired_metadata: false
                    }
                },
                context()
            )
            .await,
            ResolvedMetadataMaintenance::KnownUncommitted {
                failure: KnownUncommittedMetadataMaintenance::Planning(_),
                cleanup: novarocks_connector_api::connector::ExternalMutationFinalization::Complete
            }
        ));
        assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 0);
    }
    #[tokio::test]
    async fn cancelled_execution_wait_resumes_same_installed_session_without_resend() {
        let connector = FakeConnector::new(Mode::Pending);
        let resolver = Resolver::new(connector.clone());

        let mut session = MetadataMaintenanceSession::plan(
            &resolver,
            &connector.descriptor.catalog_name,
            novarocks_connector_types::testkit::connector_mutation_operation_id(),
            table(&connector.descriptor.catalog_name),
            MetadataMaintenanceIntent::TrinoOptimizeManifests { mv_target: None },
            context(),
        )
        .await
        .unwrap();
        let mut wait = Box::pin(session.execute());
        assert!(futures::poll!(&mut wait).is_pending());
        drop(wait);
        assert!(session.execution.is_some());
        assert!(session.connector_outcome.is_none());
        assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 1);
        assert_eq!(resolver.releases.load(Ordering::SeqCst), 0);
        connector.execution_ready.store(true, Ordering::SeqCst);
        assert!(matches!(
            session.execute().await,
            ResolvedMetadataMaintenance::KnownCommitted(_)
        ));
        assert!(matches!(
            session.execute().await,
            ResolvedMetadataMaintenance::KnownCommitted(_)
        ));
        assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 1);
        assert_eq!(connector.events.lock().unwrap().as_slice(), ["connector"]);
        drop(session);
        assert_eq!(resolver.releases.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn interrupted_begin_keeps_unknown_fact_and_never_begins_again() {
        use futures::FutureExt;
        let connector = FakeConnector::new(Mode::BeginPanic);
        let resolver = Resolver::new(connector.clone());

        let mut call = MetadataMaintenanceCall::try_new(
            &resolver,
            &connector.descriptor.catalog_name,
            novarocks_connector_types::testkit::connector_mutation_operation_id(),
            table(&connector.descriptor.catalog_name),
            MetadataMaintenanceIntent::TrinoOptimizeManifests { mv_target: None },
            context(),
        )
        .unwrap();
        let Err(cause) = std::panic::AssertUnwindSafe(call.resolve())
            .catch_unwind()
            .await
        else {
            panic!("actual begin callback must panic")
        };
        assert_eq!(cause.downcast_ref::<u32>(), Some(&71));
        assert_eq!(
            call.publication_disposition(),
            Some(novarocks_connector_types::LakePublicationDisposition::CommitUnknown)
        );
        assert!(matches!(
            call.resolve().await,
            ResolvedMetadataMaintenance::ContractFailure {
                send_state: MetadataMaintenanceSendState::PossiblySent,
                ..
            }
        ));
        assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 1);
        assert_eq!(resolver.releases.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn pending_execution_publication_fact_becomes_actual_terminal_without_resend() {
        let connector = FakeConnector::new(Mode::Pending);
        let resolver = Resolver::new(connector.clone());

        let mut call = MetadataMaintenanceCall::try_new(
            &resolver,
            &connector.descriptor.catalog_name,
            novarocks_connector_types::testkit::connector_mutation_operation_id(),
            table(&connector.descriptor.catalog_name),
            MetadataMaintenanceIntent::TrinoOptimizeManifests { mv_target: None },
            context(),
        )
        .unwrap();
        let mut wait = Box::pin(call.resolve());
        assert!(futures::poll!(&mut wait).is_pending());
        drop(wait);
        assert_eq!(
            call.publication_disposition(),
            Some(novarocks_connector_types::LakePublicationDisposition::CommitUnknown)
        );
        connector.execution_ready.store(true, Ordering::SeqCst);
        assert!(matches!(
            call.resolve().await,
            ResolvedMetadataMaintenance::KnownCommitted(_)
        ));
        assert_eq!(
            call.publication_disposition(),
            Some(novarocks_connector_types::LakePublicationDisposition::KnownCommitted)
        );
        assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 1);
    }
}
