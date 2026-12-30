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

//! Transitional reverse port for coordinator-owned `TRUNCATE TABLE` routing.
//!
//! The opaque prepared handle retains the exact SPI-4C2 lease, plan and
//! request context. Execute and one-shot read-only adjudication are separate
//! calls; the coordinator never persists or replays this prepared session.

use std::any::Any;
use std::sync::{Arc, Mutex};

use novarocks_connector_api::connector::{
    ConnectorMutationFailure, ConnectorMutationFailureKind, ExternalMutationEffect,
    ExternalMutationFinalization,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, ConnectorMutationOperationId};
use novarocks_failure_types::{
    FailureProjection, SharedFailureCause,
    connector_reason::{
        ICEBERG_COMMIT_ERROR, ICEBERG_COMMIT_STATE_UNKNOWN, ICEBERG_COMMIT_VALIDATION_CONFLICT,
    },
};

use crate::data_mutation::{
    CompletedDataMutation, DataMutationIntent, DataMutationSendState, DataMutationSession,
    KnownUncommittedDataMutation, ResolvedDataMutation,
};
use crate::kernel::DmlExecutionKernel;
use novarocks_execution_types::query_options::QueryOptions;
use novarocks_query::admitted_query_context::QueryExecutionContext;
use novarocks_sql::semantic::ObjectName;

pub use novarocks_query::service::writes::TruncateCommand;
pub struct PlanTruncateRequest {
    pub command: TruncateCommand,
    pub current_catalog: Option<String>,
    pub current_database: String,
    pub mutation_operation_id: [u8; 16],
    pub query_options: Option<QueryOptions>,
    pub execution: QueryExecutionContext,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TruncateFailureKind {
    AuthoredCommit(SharedFailureCause),
    Interrupted(novarocks_scalar_types::CompileControlError),
    InvalidRequest,
    NotFound,
    AlreadyExists,
    Conflict,
    Unauthenticated,
    PermissionDenied,
    Unsupported,
    Cancelled,
    DeadlineExceeded,
    ResourceExhausted,
    Unavailable,
    CorruptData,
    Internal,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TruncateFailure {
    pub kind: TruncateFailureKind,
    pub message: String,
}
impl TruncateFailure {
    pub fn authored_commit_cause(&self) -> Option<&SharedFailureCause> {
        match &self.kind {
            TruncateFailureKind::AuthoredCommit(cause) => Some(cause),
            _ => None,
        }
    }

    pub fn compile_control_error(&self) -> Option<novarocks_scalar_types::CompileControlError> {
        match &self.kind {
            TruncateFailureKind::Interrupted(cause) => Some(cause.clone()),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TruncateSendState {
    ConfirmedNotSent,
    PossiblySent,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TruncatePlanError {
    KnownUncommitted(TruncateFailure),
    ContractFailure {
        failure: TruncateFailure,
        send_state: TruncateSendState,
    },
}

/// Target of the statement publication attempt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TruncatePlanFacts {
    pub catalog: String,
    pub namespace: String,
    pub table: String,
    pub target_ref: String,
}

pub trait TruncatePrepared: Send + Sync {
    fn as_any(&self) -> &dyn Any;
}

pub struct PreparedTruncate {
    pub facts: TruncatePlanFacts,
    pub handle: Arc<dyn TruncatePrepared>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TruncateEffect {
    Applied,
    NoOp,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TruncateFinalization {
    Complete,
    Failed(TruncateFailure),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TruncateOutcome {
    KnownCommitted {
        effect: TruncateEffect,
        finalization: TruncateFinalization,
    },
    KnownUncommitted {
        failure: TruncateFailure,
    },
    CommitUnknown {
        failure: TruncateFailure,
    },
    ContractFailure {
        failure: TruncateFailure,
        send_state: TruncateSendState,
    },
}

/// One-to-one core capability used only by the coordinator TRUNCATE owner.
pub trait TruncateEngine: Send + Sync {
    fn plan_truncate(
        &self,
        request: PlanTruncateRequest,
    ) -> Result<PreparedTruncate, TruncatePlanError>;

    fn execute_truncate(&self, prepared: &dyn TruncatePrepared) -> TruncateOutcome;

    fn adjudicate_truncate(&self, prepared: &dyn TruncatePrepared) -> TruncateOutcome;
}

struct CorePreparedTruncate {
    session: Mutex<DataMutationSession>,
}

impl TruncatePrepared for CorePreparedTruncate {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

// A concurrent catalog replacement can change the current binding during
// private-table protection. Keep the planning pin alive through acquisition.
pub(crate) fn guarded_truncate_lease(
    controls: &dyn novarocks_connector_api::connector::ConnectorControlRegistry,
    catalog_name: &novarocks_connector_types::CatalogName,
    protect: impl FnOnce(
        &novarocks_connector_api::connector::ConnectorControlPlanningPin,
    ) -> Result<(), String>,
) -> Result<novarocks_connector_api::connector::ConnectorDataMutationSession, TruncatePlanError> {
    let planning = controls.acquire_current(catalog_name).map_err(|error| {
        plan_string_failure(format!(
            "acquire exact Iceberg generation for MV guard: {error}"
        ))
    })?;

    protect(&planning).map_err(plan_string_failure)?;
    controls
        .acquire_exact_data_mutation(planning.control_runtime_id())
        .map_err(plan_connector_failure)
}

impl TruncateEngine for DmlExecutionKernel {
    fn plan_truncate(
        &self,
        request: PlanTruncateRequest,
    ) -> Result<PreparedTruncate, TruncatePlanError> {
        let target = novarocks_catalog::resolver::resolve_existing_table_target(
            self,
            &ObjectName {
                parts: request.command.target_parts,
            },
            request.current_catalog.as_deref(),
            &request.current_database,
        )
        .map_err(|error| match error {
            novarocks_catalog::resolver::TargetResolutionError::Message(message) => {
                plan_string_failure(message)
            }
            novarocks_catalog::resolver::TargetResolutionError::Unsupported(error) => {
                plan_connector_failure(error)
            }
        })?;
        let connector_context = self
            .connector_request_context_for_execution(
                request.query_options.as_ref(),
                &request.execution,
            )
            .map_err(plan_string_failure)?;
        let pin = novarocks_catalog::connector::acquire_metadata_planning_pin(
            self.connector_control().as_ref(),
            &target.catalog,
        )
        .map_err(|e| plan_string_failure(e.to_string()))?;
        let write = pin
            .derive_write_lease()
            .map_err(|e| plan_string_failure(e.to_string()))?;
        if write.keyed_dml().is_some() {
            let stack = self
                .connector_control_host()
                .acquire_exact_write_stack(pin.control_runtime_id())
                .map_err(plan_connector_failure)?;
            let profile = stack
                .session()
                .io_profile()
                .map_err(plan_connector_failure)?;
            let capacity = request
                .execution
                .result_capacity()
                .ok_or_else(|| plan_string_failure("TRUNCATE requires a result capacity".into()))?;
            let bytes = profile.geometry().metadata_bytes().get();
            let io = novarocks_query::io_admission::MetadataIoAdmission::new(
                capacity.root_scope().clone(),
                profile,
                bytes,
            )
            .map_err(|e| plan_string_failure(e.to_string()))?;
            return Ok(PreparedTruncate {
                facts: TruncatePlanFacts {
                    catalog: target.catalog.clone(),
                    namespace: target.namespace.clone(),
                    table: target.table.clone(),
                    target_ref: "main".into(),
                },
                handle: Arc::new(RemoteTruncate {
                    kernel: self.clone(),
                    target,
                    pin,
                    write,
                    context: connector_context.with_io_admission(io.clone()),
                    io,
                }),
            });
        }
        let catalog_name =
            novarocks_connector_types::CatalogName::parse(&target.catalog).map_err(|error| {
                plan_string_failure(format!(
                    "parse Iceberg catalog identity for MV guard: {error}"
                ))
            })?;
        let lease = guarded_truncate_lease(
            self.connector_control().as_ref(),
            &catalog_name,
            |planning| {
                self.protection().check_target(
                    planning,
                    &target,
                    crate::protection::WriteMutation::Truncate,
                    connector_context.clone(),
                )
            },
        )?;
        let session = DataMutationSession::plan_on_session(
            lease,
            ConnectorMutationOperationId::from_bytes(request.mutation_operation_id),
            novarocks_connector_types::ConnectorTableIdentity {
                catalog_name: catalog_name.clone(),
                namespace: target.namespace.clone().into(),
                table: target.table.clone().into(),
            },
            DataMutationIntent::TruncateMain,
            connector_context,
        )
        .map_err(project_plan_error)?;
        let facts = TruncatePlanFacts {
            catalog: target.catalog,
            namespace: target.namespace,
            table: target.table,
            target_ref: "main".to_owned(),
        };
        Ok(PreparedTruncate {
            facts,
            handle: Arc::new(CorePreparedTruncate {
                session: Mutex::new(session),
            }),
        })
    }

    fn execute_truncate(&self, prepared: &dyn TruncatePrepared) -> TruncateOutcome {
        let prepared = match downcast_prepared(prepared) {
            Ok(prepared) => prepared,
            Err(outcome) => return outcome,
        };
        let mut session = match prepared.session.lock() {
            Ok(session) => session,
            Err(_) => return poisoned_session(),
        };
        project_outcome(session.execute_once())
    }

    fn adjudicate_truncate(&self, prepared: &dyn TruncatePrepared) -> TruncateOutcome {
        let prepared = match downcast_prepared(prepared) {
            Ok(prepared) => prepared,
            Err(outcome) => return outcome,
        };
        let mut session = match prepared.session.lock() {
            Ok(session) => session,
            Err(_) => return poisoned_session(),
        };
        project_outcome(session.adjudicate_once())
    }
}

fn downcast_prepared(
    prepared: &dyn TruncatePrepared,
) -> Result<&CorePreparedTruncate, TruncateOutcome> {
    prepared
        .as_any()
        .downcast_ref::<CorePreparedTruncate>()
        .ok_or_else(|| {
            contract_outcome(
                TruncateFailureKind::InvalidRequest,
                "foreign TRUNCATE prepared handle",
                TruncateSendState::ConfirmedNotSent,
            )
        })
}

fn poisoned_session() -> TruncateOutcome {
    contract_outcome(
        TruncateFailureKind::Internal,
        "TRUNCATE prepared session lock is poisoned",
        TruncateSendState::ConfirmedNotSent,
    )
}

fn plan_string_failure(message: String) -> TruncatePlanError {
    TruncatePlanError::KnownUncommitted(TruncateFailure {
        kind: TruncateFailureKind::InvalidRequest,
        message,
    })
}

fn plan_connector_failure(error: ConnectorError) -> TruncatePlanError {
    TruncatePlanError::KnownUncommitted(project_connector_error(error))
}

fn project_plan_error(outcome: ResolvedDataMutation) -> TruncatePlanError {
    match outcome {
        ResolvedDataMutation::KnownUncommitted { failure, cleanup } => {
            TruncatePlanError::KnownUncommitted(project_uncommitted(failure, cleanup))
        }
        ResolvedDataMutation::ContractFailure { error, send_state } => {
            TruncatePlanError::ContractFailure {
                failure: project_connector_error(error),
                send_state: project_send_state(send_state),
            }
        }
        ResolvedDataMutation::KnownCommitted(_) | ResolvedDataMutation::CommitUnknown { .. } => {
            TruncatePlanError::ContractFailure {
                failure: TruncateFailure {
                    kind: TruncateFailureKind::Internal,
                    message: "TRUNCATE planning returned a post-send outcome".to_string(),
                },
                send_state: TruncateSendState::ConfirmedNotSent,
            }
        }
    }
}

fn project_outcome(outcome: ResolvedDataMutation) -> TruncateOutcome {
    match outcome {
        ResolvedDataMutation::KnownCommitted(completed) => project_committed(*completed),
        ResolvedDataMutation::KnownUncommitted { failure, cleanup } => {
            TruncateOutcome::KnownUncommitted {
                failure: project_uncommitted(failure, cleanup),
            }
        }
        ResolvedDataMutation::CommitUnknown { failure } => TruncateOutcome::CommitUnknown {
            failure: project_mutation_failure(failure),
        },
        ResolvedDataMutation::ContractFailure { error, send_state } => {
            TruncateOutcome::ContractFailure {
                failure: project_connector_error(error),
                send_state: project_send_state(send_state),
            }
        }
    }
}

fn project_committed(completed: CompletedDataMutation) -> TruncateOutcome {
    TruncateOutcome::KnownCommitted {
        effect: match completed.effect {
            ExternalMutationEffect::Applied => TruncateEffect::Applied,
            ExternalMutationEffect::NoOp => TruncateEffect::NoOp,
        },
        finalization: match completed.finalization {
            ExternalMutationFinalization::Complete => TruncateFinalization::Complete,
            ExternalMutationFinalization::Failed(failure) => {
                TruncateFinalization::Failed(project_mutation_failure(failure))
            }
        },
    }
}

fn project_uncommitted(
    failure: KnownUncommittedDataMutation,
    cleanup: novarocks_connector_api::connector::ExternalMutationFinalization,
) -> TruncateFailure {
    let mut projected = match failure {
        KnownUncommittedDataMutation::Planning(error) => project_connector_error(error),
        KnownUncommittedDataMutation::Connector(failure) => project_mutation_failure(failure),
    };
    if projected.authored_commit_cause().is_some()
        && let ExternalMutationFinalization::Failed(error) = &cleanup
    {
        tracing::warn!(%error, "uncommitted TRUNCATE retains incomplete cleanup");
    }
    projected.message = novarocks_catalog::connector::mutation::known_uncommitted_message(
        &projected.message,
        &cleanup,
    );
    projected
}

fn project_connector_error(error: ConnectorError) -> TruncateFailure {
    TruncateFailure {
        kind: match error.kind() {
            ConnectorErrorKind::Interrupted => TruncateFailureKind::Interrupted(
                novarocks_scalar_types::CompileControlError::Source(
                    novarocks_failure_types::SharedFailureCause::new(error.clone()),
                ),
            ),
            ConnectorErrorKind::InvalidRequest => TruncateFailureKind::InvalidRequest,
            ConnectorErrorKind::NotFound => TruncateFailureKind::NotFound,
            ConnectorErrorKind::PermissionDenied => TruncateFailureKind::PermissionDenied,
            ConnectorErrorKind::Unsupported => TruncateFailureKind::Unsupported,
            ConnectorErrorKind::Cancelled => TruncateFailureKind::Cancelled,
            ConnectorErrorKind::DeadlineExceeded => TruncateFailureKind::DeadlineExceeded,
            ConnectorErrorKind::ResourceExhausted => TruncateFailureKind::ResourceExhausted,
            ConnectorErrorKind::Unavailable => TruncateFailureKind::Unavailable,
            ConnectorErrorKind::CorruptData => TruncateFailureKind::CorruptData,
            ConnectorErrorKind::Internal => TruncateFailureKind::Internal,
        },
        message: error.to_string(),
    }
}

fn project_mutation_failure(failure: ConnectorMutationFailure) -> TruncateFailure {
    if matches!(
        failure.failure_fact().reason(),
        ICEBERG_COMMIT_ERROR | ICEBERG_COMMIT_STATE_UNKNOWN | ICEBERG_COMMIT_VALIDATION_CONFLICT
    ) && let Some(cause) = failure
        .connector_source()
        .and_then(std::error::Error::source)
        .and_then(|cause| cause.downcast_ref::<SharedFailureCause>())
    {
        return TruncateFailure {
            kind: TruncateFailureKind::AuthoredCommit(cause.clone()),
            message: failure.message().to_owned(),
        };
    }
    TruncateFailure {
        kind: match failure.kind() {
            ConnectorMutationFailureKind::Interrupted => TruncateFailureKind::Interrupted(
                novarocks_scalar_types::CompileControlError::Source(
                    novarocks_failure_types::SharedFailureCause::new(failure.clone()),
                ),
            ),
            ConnectorMutationFailureKind::InvalidRequest => TruncateFailureKind::InvalidRequest,
            ConnectorMutationFailureKind::NotFound => TruncateFailureKind::NotFound,
            ConnectorMutationFailureKind::AlreadyExists => TruncateFailureKind::AlreadyExists,
            ConnectorMutationFailureKind::Conflict => TruncateFailureKind::Conflict,
            ConnectorMutationFailureKind::NamespaceNotEmpty => TruncateFailureKind::Internal,
            ConnectorMutationFailureKind::Unauthenticated => TruncateFailureKind::Unauthenticated,
            ConnectorMutationFailureKind::PermissionDenied => TruncateFailureKind::PermissionDenied,
            ConnectorMutationFailureKind::Unsupported => TruncateFailureKind::Unsupported,
            ConnectorMutationFailureKind::Cancelled => TruncateFailureKind::Cancelled,
            ConnectorMutationFailureKind::DeadlineExceeded => TruncateFailureKind::DeadlineExceeded,
            ConnectorMutationFailureKind::ResourceExhausted => {
                TruncateFailureKind::ResourceExhausted
            }
            ConnectorMutationFailureKind::Unavailable => TruncateFailureKind::Unavailable,
            ConnectorMutationFailureKind::CorruptData => TruncateFailureKind::CorruptData,
            ConnectorMutationFailureKind::Internal => TruncateFailureKind::Internal,
        },
        message: failure.message().to_string(),
    }
}

fn project_send_state(send_state: DataMutationSendState) -> TruncateSendState {
    match send_state {
        DataMutationSendState::ConfirmedNotSent => TruncateSendState::ConfirmedNotSent,
        DataMutationSendState::PossiblySent => TruncateSendState::PossiblySent,
    }
}

fn contract_outcome(
    kind: TruncateFailureKind,
    message: impl Into<String>,
    send_state: TruncateSendState,
) -> TruncateOutcome {
    TruncateOutcome::ContractFailure {
        failure: TruncateFailure {
            kind,
            message: message.into(),
        },
        send_state,
    }
}

pub(crate) struct RemoteTruncate {
    kernel: DmlExecutionKernel,
    target: novarocks_catalog::resolver::ResolvedTableTarget,
    pin: novarocks_connector_api::connector::ConnectorControlPlanningPin,
    write: novarocks_connector_api::connector::ConnectorWrite,
    context: novarocks_connector_api::connector::ConnectorRequestContext,
    io: Arc<novarocks_query::io_admission::MetadataIoAdmission>,
}

impl TruncatePrepared for RemoteTruncate {
    fn as_any(&self) -> &dyn Any {
        self
    }
}
impl RemoteTruncate {
    pub(crate) async fn execute(
        &self,
        owner: &novarocks_query::cancellation::deadlines::StatementContext,
    ) -> Result<(), novarocks_query::session_error::QueryServiceError> {
        use novarocks_connector_api::connector::keyed_dml::{CommandChoice, TableCommand};
        use novarocks_query::session_error::QueryServiceError;
        use std::task::Poll;
        let failure = |e| QueryServiceError::from_failure_cause(SharedFailureCause::new(e));
        let operation = async {
            let original = super::mutation_match_read::load_row_mutation_target(
                &self.target,
                self.pin.clone(),
                &self.context,
            )
            .await
            .map_err(|error| {
                novarocks_query::command_result::routed_execution_service_error(
                    crate::actions::dml_result::<()>(Err(error.into_dml_error(None))).unwrap_err(),
                )
            })?;
            self.kernel.protection().check_admitted(
                &self.pin,
                &self.target,
                crate::protection::WriteMutation::Truncate,
                original.metadata(),
                self.context.clone(),
            )?;
            match self
                .write
                .keyed_dml()
                .expect("pinned command owner")
                .command(original.metadata(), TableCommand::Truncate, &self.context)
                .await
                .map_err(failure)?
            {
                CommandChoice::NoCount => Ok(()),
                _ => Err(failure(ConnectorError::new(
                    ConnectorErrorKind::CorruptData,
                    "TRUNCATE requires a complete command without a row count",
                ))),
            }
        };
        let mut operation = std::pin::pin!(operation);
        let result = std::future::poll_fn(|cx| match self.io.poll_progress(owner, cx) {
            Ok(false) => Poll::Pending,
            Ok(true) => operation.as_mut().poll(cx),
            Err(e) => Poll::Ready(Err(
                novarocks_query::statement_computation::statement_work_error(e),
            )),
        })
        .await;
        let closed = std::future::poll_fn(|cx| self.io.poll_quiescent(owner, cx)).await;
        result.and(closed.map_err(novarocks_query::statement_computation::statement_work_error))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reverse_port_is_object_safe() {
        fn accepts_object_safe_port(_: &dyn TruncateEngine) {}
        let _ = accepts_object_safe_port;
    }

    #[test]
    fn resource_exhausted_plan_preflight_is_known_uncommitted() {
        let outcome = ResolvedDataMutation::KnownUncommitted {
            failure: KnownUncommittedDataMutation::Planning(ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "Iceberg TRUNCATE planning ran out of memory",
            )),
            cleanup: novarocks_connector_api::connector::ExternalMutationFinalization::Complete,
        };
        assert!(matches!(
            project_plan_error(outcome),
            TruncatePlanError::KnownUncommitted(TruncateFailure {
                kind: TruncateFailureKind::ResourceExhausted,
                ..
            })
        ));
    }
}
