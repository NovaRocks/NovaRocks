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
    ExternalMutationEvidence, ExternalMutationFinalization,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, ConnectorMutationOperationId};
use novarocks_failure_types::{
    FailureProjection, SharedFailureCause,
    connector_reason::{
        ICEBERG_COMMIT_ERROR, ICEBERG_COMMIT_STATE_UNKNOWN, ICEBERG_COMMIT_VALIDATION_CONFLICT,
    },
};

use crate::connector::data_mutation::{
    CompletedDataMutation, DataMutationDispatchState, DataMutationIntent, DataMutationSession,
    KnownUncommittedDataMutation, ResolvedDataMutation,
};
use crate::query_execution::kernels::DmlExecutionKernel;
use novarocks_query::admitted_query_context::QueryExecutionContext;
use novarocks_rpc_codec::lifecycle::QueryOptions;
use novarocks_sql::semantic::ObjectName;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TruncateCommand {
    pub target_parts: Vec<String>,
    pub target: TruncateTarget,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TruncateTarget {
    Main,
    WholeBranch(String),
}

impl TruncateTarget {
    fn ref_name(&self) -> &str {
        match self {
            Self::Main => "main",
            Self::WholeBranch(name) => name,
        }
    }
}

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
    pub(crate) fn authored_commit_cause(&self) -> Option<&SharedFailureCause> {
        match &self.kind {
            TruncateFailureKind::AuthoredCommit(cause) => Some(cause),
            _ => None,
        }
    }

    pub(crate) fn compile_control_error(
        &self,
    ) -> Option<novarocks_scalar_types::CompileControlError> {
        match &self.kind {
            TruncateFailureKind::Interrupted(cause) => Some(cause.clone()),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TruncateDispatchState {
    ConfirmedNotDispatched,
    PossiblyDispatched,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TruncatePlanError {
    KnownUncommitted(TruncateFailure),
    ContractFailure {
        failure: TruncateFailure,
        dispatch: TruncateDispatchState,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TruncatePlanSummary {
    pub file_count: u32,
    pub row_count: u64,
    pub total_bytes: u64,
}

/// Provider-neutral facts that the coordinator persists before execute.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TruncatePlanFacts {
    pub catalog: String,
    pub namespace: String,
    pub table: String,
    pub target_ref: String,
    pub provider_id: String,
    pub instance_id: String,
    pub incarnation: [u8; 16],
    pub mutation_operation_id: [u8; 16],
    pub request_digest: [u8; 32],
    pub plan_digest: [u8; 32],
    pub state_digest: [u8; 32],
    pub summary: TruncatePlanSummary,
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
pub struct TruncateReceipt {
    pub provider_id: String,
    pub instance_id: String,
    pub incarnation: [u8; 16],
    pub mutation_operation_id: [u8; 16],
    pub operation_kind: String,
    pub request_digest: [u8; 32],
    pub plan_digest: [u8; 32],
    pub state_digest: [u8; 32],
    pub summary: TruncatePlanSummary,
    pub opaque_payload: Vec<u8>,
    pub opaque_payload_digest: [u8; 32],
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TruncateFinalization {
    Complete,
    Failed(TruncateFailure),
}

/// Lossless SPI-owned evidence encoding. Coordinator persists these opaque bytes
/// and returns them unchanged; it never parses provider-private payloads.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TruncateEvidence {
    pub schema_version: u16,
    pub digest: [u8; 32],
    pub wire_bytes: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
#[expect(
    clippy::large_enum_variant,
    reason = "The external TRUNCATE outcome retains its direct typed payload contract."
)]
pub enum TruncateOutcome {
    KnownCommitted {
        effect: TruncateEffect,
        receipt: TruncateReceipt,
        finalization: TruncateFinalization,
    },
    KnownUncommitted {
        failure: TruncateFailure,
    },
    CommitUnknown {
        failure: TruncateFailure,
        evidence: TruncateEvidence,
    },
    ContractFailure {
        failure: TruncateFailure,
        dispatch: TruncateDispatchState,
    },
}

/// One-to-one core capability used only by the coordinator TRUNCATE owner.
pub trait TruncateEngine: Send + Sync {
    fn plan_truncate(
        &self,
        request: PlanTruncateRequest,
    ) -> Result<PreparedTruncate, TruncatePlanError>;

    fn execute_truncate(&self, prepared: &dyn TruncatePrepared) -> TruncateOutcome;

    fn adjudicate_truncate(
        &self,
        prepared: &dyn TruncatePrepared,
        evidence: &TruncateEvidence,
    ) -> TruncateOutcome;
}

struct CorePreparedTruncate {
    session: Mutex<DataMutationSession>,
}

impl TruncatePrepared for CorePreparedTruncate {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl TruncateEngine for DmlExecutionKernel {
    fn plan_truncate(
        &self,
        request: PlanTruncateRequest,
    ) -> Result<PreparedTruncate, TruncatePlanError> {
        if request.command.target.ref_name().is_empty() {
            return Err(TruncatePlanError::KnownUncommitted(TruncateFailure {
                kind: TruncateFailureKind::InvalidRequest,
                message: "TRUNCATE target ref must not be empty".to_string(),
            }));
        }
        let target = crate::catalog_application::resolver::resolve_existing_table_target(
            self,
            &ObjectName {
                parts: request.command.target_parts,
            },
            request.current_catalog.as_deref(),
            &request.current_database,
        )
        .map_err(|error| match error {
            crate::catalog_application::resolver::TargetResolutionError::Message(message) => {
                plan_string_failure(message)
            }
            crate::catalog_application::resolver::TargetResolutionError::Unsupported(error) => {
                plan_connector_failure(error)
            }
        })?;
        if target.provider_id.as_str() != "iceberg" {
            return Err(plan_string_failure(format!(
                "TRUNCATE TABLE only supports iceberg tables: {}.{}",
                target.namespace, target.table
            )));
        }
        crate::mv::domain::iceberg_guard::reject_if_iceberg_mv_table_with_ports(
            self.connector_control().as_ref(),
            self.mv_storage_observation().as_ref(),
            self.mv_readiness().as_ref(),
            &target,
            crate::mv::domain::iceberg_guard::IcebergMvUserMutation::Truncate,
        )
        .map_err(plan_string_failure)?;
        let connector_context = self
            .connector_request_context_for_execution(
                request.query_options.as_ref(),
                &request.execution,
            )
            .map_err(plan_string_failure)?;
        let instance_id = novarocks_connector_types::ConnectorInstanceId::parse(&target.catalog)
            .map_err(|error| plan_connector_failure(error.into()))?;
        let session = DataMutationSession::plan(
            self.connector_control().as_ref(),
            &instance_id,
            ConnectorMutationOperationId::from_bytes(request.mutation_operation_id),
            novarocks_connector_types::ConnectorTableIdentity {
                instance_id: instance_id.clone(),
                namespace: target.namespace.clone().into(),
                table: target.table.clone().into(),
            },
            match &request.command.target {
                TruncateTarget::Main => DataMutationIntent::TruncateMain,
                TruncateTarget::WholeBranch(name) => DataMutationIntent::truncate(name.as_str()),
            },
            connector_context,
        )
        .map_err(project_plan_error)?;
        let descriptor = session.descriptor_ref();
        let plan = session.plan_ref();
        let summary = plan.summary();
        let facts = TruncatePlanFacts {
            catalog: target.catalog,
            namespace: target.namespace,
            table: target.table,
            target_ref: request.command.target.ref_name().to_owned(),
            provider_id: descriptor.provider_id.as_str().to_string(),
            instance_id: descriptor.instance_id.as_str().to_string(),
            incarnation: plan.owner().incarnation.to_bytes(),
            mutation_operation_id: plan.operation_id().to_bytes(),
            request_digest: plan.request_digest(),
            plan_digest: plan.plan_digest(),
            state_digest: plan.state_digest(),
            summary: TruncatePlanSummary {
                file_count: summary.file_count(),
                row_count: summary.row_count(),
                total_bytes: summary.total_bytes(),
            },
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

    fn adjudicate_truncate(
        &self,
        prepared: &dyn TruncatePrepared,
        evidence: &TruncateEvidence,
    ) -> TruncateOutcome {
        let prepared = match downcast_prepared(prepared) {
            Ok(prepared) => prepared,
            Err(outcome) => return outcome,
        };
        let evidence = match ExternalMutationEvidence::try_from_wire_v1(&evidence.wire_bytes) {
            Ok(decoded)
                if decoded.schema_version() == evidence.schema_version
                    && decoded.digest() == evidence.digest =>
            {
                decoded
            }
            Ok(_) => {
                return contract_outcome(
                    TruncateFailureKind::CorruptData,
                    "TRUNCATE evidence digest or schema version does not match its wire bytes",
                    TruncateDispatchState::ConfirmedNotDispatched,
                );
            }
            Err(error) => return project_contract_error(error, false),
        };
        let mut session = match prepared.session.lock() {
            Ok(session) => session,
            Err(_) => return poisoned_session(),
        };
        project_outcome(session.adjudicate_once(evidence))
    }
}

#[expect(
    clippy::result_large_err,
    reason = "The externally visible TRUNCATE outcome preserves its typed failure payload."
)]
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
                TruncateDispatchState::ConfirmedNotDispatched,
            )
        })
}

fn poisoned_session() -> TruncateOutcome {
    contract_outcome(
        TruncateFailureKind::Internal,
        "TRUNCATE prepared session lock is poisoned",
        TruncateDispatchState::ConfirmedNotDispatched,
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
        ResolvedDataMutation::ContractFailure { error, dispatch } => {
            TruncatePlanError::ContractFailure {
                failure: project_connector_error(error),
                dispatch: project_dispatch(dispatch),
            }
        }
        ResolvedDataMutation::KnownCommitted(_) | ResolvedDataMutation::CommitUnknown { .. } => {
            TruncatePlanError::ContractFailure {
                failure: TruncateFailure {
                    kind: TruncateFailureKind::Internal,
                    message: "TRUNCATE planning returned a post-dispatch outcome".to_string(),
                },
                dispatch: TruncateDispatchState::ConfirmedNotDispatched,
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
        ResolvedDataMutation::CommitUnknown { failure, evidence } => {
            match evidence.try_to_wire_v1() {
                Ok(wire) => TruncateOutcome::CommitUnknown {
                    failure: project_mutation_failure(failure),
                    evidence: TruncateEvidence {
                        schema_version: evidence.schema_version(),
                        digest: evidence.digest(),
                        wire_bytes: wire.to_vec(),
                    },
                },
                Err(error) => project_contract_error(error, true),
            }
        }
        ResolvedDataMutation::ContractFailure { error, dispatch } => {
            TruncateOutcome::ContractFailure {
                failure: project_connector_error(error),
                dispatch: project_dispatch(dispatch),
            }
        }
    }
}

fn project_committed(completed: CompletedDataMutation) -> TruncateOutcome {
    let summary = completed.receipt.summary();
    let receipt = TruncateReceipt {
        provider_id: completed
            .receipt
            .descriptor()
            .provider_id
            .as_str()
            .to_string(),
        instance_id: completed
            .receipt
            .descriptor()
            .instance_id
            .as_str()
            .to_string(),
        incarnation: completed.receipt.incarnation().to_bytes(),
        mutation_operation_id: completed.receipt.operation_id().to_bytes(),
        operation_kind: completed.receipt.operation_kind().to_string(),
        request_digest: completed.receipt.request_digest(),
        plan_digest: completed.receipt.plan_digest(),
        state_digest: completed.receipt.state_digest(),
        summary: TruncatePlanSummary {
            file_count: summary.file_count(),
            row_count: summary.row_count(),
            total_bytes: summary.total_bytes(),
        },
        opaque_payload: completed.receipt.provider_payload().to_vec(),
        opaque_payload_digest: completed.receipt.provider_payload_digest(),
    };
    TruncateOutcome::KnownCommitted {
        effect: match completed.effect {
            ExternalMutationEffect::Applied => TruncateEffect::Applied,
            ExternalMutationEffect::NoOp => TruncateEffect::NoOp,
        },
        receipt,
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
        KnownUncommittedDataMutation::Provider(failure) => project_mutation_failure(failure),
    };
    if projected.authored_commit_cause().is_some()
        && let ExternalMutationFinalization::Failed(error) = &cleanup
    {
        tracing::warn!(%error, "uncommitted TRUNCATE retains incomplete cleanup");
    }
    projected.message =
        crate::connector::mutation::known_uncommitted_message(&projected.message, &cleanup);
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

fn project_dispatch(dispatch: DataMutationDispatchState) -> TruncateDispatchState {
    match dispatch {
        DataMutationDispatchState::ConfirmedNotDispatched => {
            TruncateDispatchState::ConfirmedNotDispatched
        }
        DataMutationDispatchState::PossiblyDispatched => TruncateDispatchState::PossiblyDispatched,
    }
}

fn project_contract_error(error: ConnectorError, possibly_dispatched: bool) -> TruncateOutcome {
    TruncateOutcome::ContractFailure {
        failure: project_connector_error(error),
        dispatch: if possibly_dispatched {
            TruncateDispatchState::PossiblyDispatched
        } else {
            TruncateDispatchState::ConfirmedNotDispatched
        },
    }
}

fn contract_outcome(
    kind: TruncateFailureKind,
    message: impl Into<String>,
    dispatch: TruncateDispatchState,
) -> TruncateOutcome {
    TruncateOutcome::ContractFailure {
        failure: TruncateFailure {
            kind,
            message: message.into(),
        },
        dispatch,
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
                "Iceberg TRUNCATE evidence exceeds durable wire cap",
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
