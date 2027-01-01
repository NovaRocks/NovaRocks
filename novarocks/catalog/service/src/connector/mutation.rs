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

//! Application-side execution of one external catalog mutation.

use novarocks_connector_api::connector::{
    ConnectorCatalogMutationOperation, ConnectorCatalogMutationReceipt,
    ConnectorCatalogMutationReceiving, ConnectorCatalogMutationReconcileRequest,
    ConnectorCatalogMutationRequest, ConnectorCatalogMutationResolver,
    ConnectorCatalogMutationSession, ConnectorMutationFailure, ConnectorMutationFailureKind,
    ConnectorRequestContext, ExternalMutationEffect, ExternalMutationEvidence,
    ExternalMutationFinalization, ExternalMutationOutcome,
};
use novarocks_connector_types::{
    CatalogName, ConnectorError, ConnectorErrorKind, ConnectorMutationOperationId,
};

use novarocks_failure_types::{
    FailureFact, FailureProjection, connector_reason::CatalogDdlFailure,
};
use novarocks_query::{api::CommandError, engine_error::EngineError};
use std::fmt;

#[derive(Clone, Debug)]
pub struct CompletedCatalogMutation {
    pub effect: novarocks_connector_api::connector::ExternalMutationEffect,
    pub finalization: ExternalMutationFinalization,
    pub cleanup: ExternalMutationFinalization,
}

/// Connector outcome after the application has performed its one permitted
/// authoritative reconciliation. Consumers that own durable state machines
/// must use this instead of inferring commit state from an EngineError string.
#[derive(Clone, Debug)]
pub enum ResolvedCatalogMutation {
    KnownCommitted(CompletedCatalogMutation),
    KnownUncommitted {
        failure: ConnectorMutationFailure,
        cleanup: ExternalMutationFinalization,
    },
    CommitUnknown {
        failure: ConnectorMutationFailure,
        evidence: ExternalMutationEvidence,
    },
    /// A local SPI contract failure. This is deliberately distinct from a
    /// connector outcome: a caller with durable recovery must know whether the
    /// operation was definitely never sent to the connector.
    ContractFailure {
        error: ConnectorError,
        send_state: MutationSendState,
    },
}

/// What the application can prove about send when the SPI boundary itself
/// fails. It must not be inferred from a connector error string.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MutationSendState {
    ConfirmedNotSent,
    PossiblySent,
}

/// Cleanup failure accompanies the definite publication failure; it never
/// changes the verdict or makes the mutation eligible for a replay.
pub fn known_uncommitted_message(
    failure: impl std::fmt::Display,
    cleanup: &ExternalMutationFinalization,
) -> String {
    match cleanup {
        ExternalMutationFinalization::Complete => failure.to_string(),
        ExternalMutationFinalization::Failed(error) => {
            format!("{failure}; artifact cleanup failed: {error}")
        }
    }
}

/// Executes an external mutation once. A connector may return `CommitUnknown`
/// only with evidence; this adapter reconciles that evidence on the same
/// generation-fenced lease and deliberately never replays the mutation.
// Design: ADR-0017 (docs/adr/ADR-0017-connector-catalog-mutation-outcomes.md)
pub fn execute_catalog_mutation(
    resolver: &dyn ConnectorCatalogMutationResolver,
    catalog_name: &CatalogName,
    operation: ConnectorCatalogMutationOperation,
    context: ConnectorRequestContext,
) -> Result<CompletedCatalogMutation, String> {
    present_catalog_mutation_result(resolve_catalog_mutation(
        resolver,
        catalog_name,
        operation,
        context,
    ))
}

/// CREATE's command boundary retains the original Connector fact and the
/// independent publication verdict. Legacy String callers keep their existing
/// presentation entry below; they cannot recover a typed fact from that text.
pub fn execute_catalog_mutation_for_command(
    resolver: &dyn ConnectorCatalogMutationResolver,
    catalog_name: &CatalogName,
    operation: ConnectorCatalogMutationOperation,
    context: ConnectorRequestContext,
) -> Result<CompletedCatalogMutation, CommandError> {
    present_catalog_mutation_command_result(resolve_catalog_mutation(
        resolver,
        catalog_name,
        operation,
        context,
    ))
}

/// Executes and presents a mutation through the exact lease retained during
/// admission and metadata guards, including its one permitted reconciliation.
pub fn execute_catalog_mutation_with_lease(
    lease: &novarocks_connector_api::connector::ConnectorCatalogMutationSession,
    operation_id: ConnectorMutationOperationId,
    operation: ConnectorCatalogMutationOperation,
    context: ConnectorRequestContext,
) -> Result<CompletedCatalogMutation, CommandError> {
    present_catalog_mutation_command_result(resolve_catalog_mutation_with_lease(
        lease,
        operation_id,
        operation,
        context,
    ))
}

pub(crate) fn present_catalog_mutation_result(
    result: ResolvedCatalogMutation,
) -> Result<CompletedCatalogMutation, String> {
    match result {
        ResolvedCatalogMutation::KnownCommitted(completed) => {
            if let ExternalMutationFinalization::Failed(error) = &completed.cleanup {
                tracing::warn!(%error, "committed catalog mutation retains incomplete cleanup");
            }
            if let ExternalMutationFinalization::Failed(failure) = &completed.finalization {
                Err(
                    EngineError::commit_known_committed_finalize_failed(failure.to_string())
                        .to_string(),
                )
            } else {
                Ok(completed)
            }
        }
        ResolvedCatalogMutation::KnownUncommitted { failure, cleanup } => Err(
            EngineError::commit_known_uncommitted(known_uncommitted_message(failure, &cleanup))
                .to_string(),
        ),
        ResolvedCatalogMutation::CommitUnknown { failure, .. } => {
            Err(EngineError::commit_unknown(failure.to_string()).to_bracketed_user_message())
        }
        ResolvedCatalogMutation::ContractFailure { error, .. } => Err(error.to_string()),
    }
}

/// Keep the actual producer cause; a message never selects a command class.
pub fn command_error_from_connector(error: ConnectorError) -> novarocks_query::api::CommandError {
    let cause = connector_failure_cause(error);
    let control = cause
        .downcast_ref::<novarocks_scalar_types::CompileControlError>()
        .cloned();
    let user = PublicRefusal::of(&cause).map(|refusal| refusal.user_error(cause.detail()));
    command_failure_with_projection(cause, user).with_compile_control(control)
}

/// A connector refusal that has its own public error name.
#[derive(Clone, Copy)]
enum PublicRefusal {
    TableProperty,
    DefaultValue,
    DefaultArgument,
}

impl PublicRefusal {
    fn of(cause: &novarocks_failure_types::SharedFailureCause) -> Option<Self> {
        use novarocks_connector_types::{InvalidColumnDefault, InvalidTableProperty};
        if cause.failure_fact().class() != novarocks_failure_types::FailureClass::Data {
            return None;
        }
        if cause.downcast_ref::<InvalidTableProperty>().is_some() {
            return Some(Self::TableProperty);
        }
        cause
            .downcast_ref::<InvalidColumnDefault>()
            .map(|refusal| match refusal {
                InvalidColumnDefault::Value(_) => Self::DefaultValue,
                InvalidColumnDefault::Argument(_) => Self::DefaultArgument,
            })
    }

    fn user_error(self, detail: &str) -> novarocks_user_error::UserError {
        match self {
            Self::TableProperty => novarocks_query::sql::property_admit::DdlPropertyScope::Table
                .without_location(detail),
            Self::DefaultValue => crate::statement::invalid_default_value(detail),
            Self::DefaultArgument => crate::statement::invalid_default_argument(detail),
        }
    }
}

fn command_failure_with_projection(
    cause: novarocks_failure_types::SharedFailureCause,
    user: Option<novarocks_user_error::UserError>,
) -> CommandError {
    match user {
        Some(user) => CommandError::from_user_error_with_cause(user, cause),
        None => CommandError::from_failure_cause(cause),
    }
}

fn connector_failure_cause(error: ConnectorError) -> novarocks_failure_types::SharedFailureCause {
    std::error::Error::source(&error)
        .and_then(|source| source.downcast_ref::<novarocks_failure_types::SharedFailureCause>())
        .cloned()
        .unwrap_or_else(|| novarocks_failure_types::SharedFailureCause::new(error))
}

fn mutation_failure_cause(
    failure: &ConnectorMutationFailure,
) -> novarocks_failure_types::SharedFailureCause {
    match failure.connector_source() {
        Some(error) => connector_failure_cause(error.clone()),
        None => novarocks_failure_types::SharedFailureCause::new(failure.clone()),
    }
}

/// The original outcome retains cleanup and unresolved evidence independently
/// of its primary cause. This wrapper performs no I/O or reconciliation.
#[derive(Debug)]
struct CatalogMutationCommandFailure {
    primary: novarocks_failure_types::SharedFailureCause,
    outcome: ResolvedCatalogMutation,
    ddl: Option<CatalogDdlFailure>,
}
impl fmt::Display for CatalogMutationCommandFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(ddl) = &self.ddl {
            return fmt::Display::fmt(ddl, formatter);
        }
        match &self.outcome {
            ResolvedCatalogMutation::KnownUncommitted { failure, cleanup } => {
                let detail = failure
                    .connector_source()
                    .and_then(ConnectorError::public_failure_detail)
                    .map_or_else(|| failure.to_string(), str::to_owned);
                formatter.write_str(&known_uncommitted_message(detail, cleanup))
            }
            ResolvedCatalogMutation::CommitUnknown { failure, .. } => formatter.write_str(
                &EngineError::commit_unknown(failure.to_string()).to_bracketed_user_message(),
            ),
            ResolvedCatalogMutation::KnownCommitted(completed) => {
                let ExternalMutationFinalization::Failed(failure) = &completed.finalization else {
                    unreachable!("successful finalization is not a command failure")
                };
                match completed.effect {
                    novarocks_connector_api::connector::ExternalMutationEffect::Applied => write!(
                        formatter,
                        "{}",
                        EngineError::commit_known_committed_finalize_failed(failure.to_string())
                    ),
                    novarocks_connector_api::connector::ExternalMutationEffect::NoOp => {
                        fmt::Display::fmt(failure, formatter)
                    }
                }
            }
            ResolvedCatalogMutation::ContractFailure { error, .. } => {
                fmt::Display::fmt(error, formatter)
            }
        }
    }
}
impl std::error::Error for CatalogMutationCommandFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match &self.outcome {
            ResolvedCatalogMutation::KnownUncommitted { failure, .. }
                if failure.existing_object().is_some() =>
            {
                Some(failure)
            }
            _ => Some(&self.primary),
        }
    }
}
impl FailureProjection for CatalogMutationCommandFailure {
    fn failure_fact(&self) -> FailureFact {
        self.ddl.as_ref().map_or_else(
            || self.primary.failure_fact(),
            FailureProjection::failure_fact,
        )
    }
}

#[cfg(any(test, feature = "test-support"))]
pub fn original_catalog_command_outcome(error: &CommandError) -> &ResolvedCatalogMutation {
    &error
        .failure_cause()
        .expect("catalog command failure")
        .downcast_ref::<CatalogMutationCommandFailure>()
        .expect("original catalog mutation outcome")
        .outcome
}

/// A schema admission code can only be projected from the exact original
/// uncommitted namespace verdict, never a source or effect-unknown error.
pub fn namespace_already_exists(error: &novarocks_query::session_error::QueryServiceError) -> bool {
    let Some(original) = error
        .failure_cause()
        .and_then(|cause| cause.downcast_ref::<CatalogMutationCommandFailure>())
    else {
        return false;
    };
    matches!(
        &original.outcome,
        ResolvedCatalogMutation::KnownUncommitted { failure, .. }
            if failure.kind() == novarocks_connector_api::connector::ConnectorMutationFailureKind::AlreadyExists
    )
}

/// Project the original mutation verdict before any legacy String adapter.
/// NoOp is an actual effect fact, not an Applied publication.
pub fn present_catalog_mutation_command_result(
    result: ResolvedCatalogMutation,
) -> Result<CompletedCatalogMutation, CommandError> {
    present_command_result(result, None)
}

pub fn schema_not_empty_message(namespace: &str) -> String {
    format!("Cannot drop non-empty schema '{namespace}'")
}

/// Project a definitive DROP SCHEMA rejection while retaining its original
/// Connector diagnosis and cleanup as independent facts.
pub fn present_drop_namespace_result(
    namespace: &str,
    result: ResolvedCatalogMutation,
) -> Result<CompletedCatalogMutation, CommandError> {
    let ddl = matches!(
        &result,
        ResolvedCatalogMutation::KnownUncommitted { failure, .. }
            if failure.kind() == ConnectorMutationFailureKind::NamespaceNotEmpty
    )
    .then(|| CatalogDdlFailure::SchemaNotEmpty(schema_not_empty_message(namespace)));
    present_command_result(result, ddl)
}

fn present_command_result(
    result: ResolvedCatalogMutation,
    ddl: Option<CatalogDdlFailure>,
) -> Result<CompletedCatalogMutation, novarocks_query::api::CommandError> {
    use novarocks_query::api::StatementExternalEffectDisposition as D;
    let (primary, disposition) = match &result {
        ResolvedCatalogMutation::KnownCommitted(completed) => {
            if let ExternalMutationFinalization::Failed(error) = &completed.cleanup {
                tracing::warn!(%error, "committed catalog mutation retains incomplete cleanup");
            }
            let ExternalMutationFinalization::Failed(failure) = &completed.finalization else {
                let ResolvedCatalogMutation::KnownCommitted(completed) = result else {
                    unreachable!()
                };
                return Ok(completed);
            };
            (
                mutation_failure_cause(failure),
                match completed.effect {
                    ExternalMutationEffect::Applied => Some(D::KnownCommitted),
                    ExternalMutationEffect::NoOp => None,
                },
            )
        }
        ResolvedCatalogMutation::KnownUncommitted { failure, .. } => {
            (mutation_failure_cause(failure), Some(D::KnownUncommitted))
        }
        ResolvedCatalogMutation::CommitUnknown { failure, evidence } => {
            tracing::debug!(
                operation_id = ?evidence.operation_id(),
                operation_kind = ?evidence.operation_kind(),
                "Catalog mutation commit remains unknown after reconciliation"
            );
            (mutation_failure_cause(failure), Some(D::CommitUnknown))
        }
        ResolvedCatalogMutation::ContractFailure { error, send_state } => (
            connector_failure_cause(error.clone()),
            match send_state {
                // Lease or original capability validation failed before the Connector call.
                MutationSendState::ConfirmedNotSent => Some(D::KnownUncommitted),
                MutationSendState::PossiblySent => Some(D::CommitUnknown),
            },
        ),
    };
    let control = primary
        .downcast_ref::<novarocks_scalar_types::CompileControlError>()
        .cloned();
    // Classify only the real primary marker before wrapping the entire outcome.
    // The public message still includes original cleanup/publication diagnostics.
    let refusal = PublicRefusal::of(&primary);
    let cause = novarocks_failure_types::SharedFailureCause::new(CatalogMutationCommandFailure {
        primary,
        outcome: result,
        ddl,
    });
    let user = refusal.map(|refusal| refusal.user_error(cause.detail()));
    Err(command_failure_with_projection(cause, user)
        .with_compile_control(control)
        .with_external_effect_disposition(disposition))
}

/// Executes once and, only for `CommitUnknown`, reconciles once through the
/// same generation-fenced lease. Outer errors are SPI contract failures; every
/// connector/network/store result stays in the typed state space.
pub fn resolve_catalog_mutation(
    resolver: &dyn ConnectorCatalogMutationResolver,
    catalog_name: &CatalogName,
    operation: ConnectorCatalogMutationOperation,
    context: ConnectorRequestContext,
) -> ResolvedCatalogMutation {
    let lease = match resolver.acquire_current_mutation(catalog_name) {
        Ok(lease) => lease,
        Err(error) => {
            return ResolvedCatalogMutation::ContractFailure {
                error,
                send_state: MutationSendState::ConfirmedNotSent,
            };
        }
    };
    resolve_catalog_mutation_with_lease(
        &lease,
        ConnectorMutationOperationId::from_bytes(uuid::Uuid::now_v7().into_bytes()),
        operation,
        context,
    )
}

/// Executes one mutation through an already-retained exact lease.
///
/// This is deliberately separate from [`resolve_catalog_mutation`]: a caller
/// that acquired a planning generation may derive a mutation lease from it and
/// must not silently acquire a newer current generation for the external
/// mutation.
pub fn resolve_catalog_mutation_with_lease(
    lease: &novarocks_connector_api::connector::ConnectorCatalogMutationSession,
    operation_id: ConnectorMutationOperationId,
    operation: ConnectorCatalogMutationOperation,
    context: ConnectorRequestContext,
) -> ResolvedCatalogMutation {
    if let Err(error) = context.check_catalog_mutation(operation_id, &operation) {
        return ResolvedCatalogMutation::ContractFailure {
            error,
            send_state: MutationSendState::ConfirmedNotSent,
        };
    }
    let outcome = match lease.execute_operation(operation_id, operation, context.clone()) {
        Ok(outcome) => outcome,
        Err(error) => {
            return ResolvedCatalogMutation::ContractFailure {
                error,
                send_state: MutationSendState::PossiblySent,
            };
        }
    };
    resolve_outcome(lease, outcome, context)
}

/// Invokes the catalog mutation connector once without reconciliation.
///
/// A caller that owns a publication identity with a terminal `CommitUnknown`
/// contract must use this entry point.  It receives the connector's first
/// outcome unchanged and must not inspect, replay, clean up, or project after
/// an unknown result.
pub fn invoke_catalog_mutation_once_with_lease(
    lease: &novarocks_connector_api::connector::ConnectorCatalogMutationSession,
    operation_id: ConnectorMutationOperationId,
    operation: ConnectorCatalogMutationOperation,
    context: ConnectorRequestContext,
) -> ResolvedCatalogMutation {
    if let Err(error) = context.check_catalog_mutation(operation_id, &operation) {
        return ResolvedCatalogMutation::ContractFailure {
            error,
            send_state: MutationSendState::ConfirmedNotSent,
        };
    }
    match lease.execute_operation(operation_id, operation, context) {
        Ok(outcome) => resolved_catalog_mutation_outcome(outcome),
        Err(error) => ResolvedCatalogMutation::ContractFailure {
            error,
            send_state: MutationSendState::PossiblySent,
        },
    }
}

/// Invoke the original asynchronous mutation once. The caller retains both
/// this future and receiving across cancelled borrows, then reads the original
/// validated outcome without taking or replaying it. No reconciliation occurs.
pub async fn invoke_catalog_mutation_once_with_lease_async_in(
    lease: &novarocks_connector_api::connector::ConnectorCatalogMutationSession,
    operation_id: ConnectorMutationOperationId,
    operation: ConnectorCatalogMutationOperation,
    context: ConnectorRequestContext,
    receiving: &novarocks_connector_api::connector::ConnectorCatalogMutationReceiving,
) -> Result<(), ConnectorError> {
    lease
        .execute_operation_async_in(operation_id, operation, context, receiving)
        .await
}

/// Project the first validated outcome from the receiving retained by the
/// caller. The caller separately verifies the Connector's actual exit.
pub fn observed_catalog_mutation_result(
    receiving: &ConnectorCatalogMutationReceiving,
    call: Result<(), ConnectorError>,
) -> ResolvedCatalogMutation {
    let observed = receiving.observation();
    let error = match observed.validated_outcome() {
        Some(Ok(outcome)) => return resolved_catalog_mutation_outcome(outcome.clone()),
        Some(Err(error)) => error.clone(),
        None => call.err().unwrap_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::Internal,
                "Original catalog mutation did not return a validated outcome",
            )
        }),
    };
    ResolvedCatalogMutation::ContractFailure {
        error,
        send_state: if observed.connector_call_started() {
            MutationSendState::PossiblySent
        } else {
            MutationSendState::ConfirmedNotSent
        },
    }
}

/// Run the one authoritative asynchronous observation of a validated Unknown.
/// The original verdict survives failed, negative and unresolved observations.
pub async fn reconcile_catalog_mutation_once_async_in(
    lease: &ConnectorCatalogMutationSession,
    original: &ConnectorCatalogMutationRequest,
    result: ResolvedCatalogMutation,
    receiving: &ConnectorCatalogMutationReceiving,
) -> ResolvedCatalogMutation {
    let ResolvedCatalogMutation::CommitUnknown { evidence, .. } = &result else {
        return result;
    };
    let call = lease
        .reconcile_async_in(
            original,
            ConnectorCatalogMutationReconcileRequest {
                evidence: evidence.clone(),
                context: original.context.clone(),
            },
            receiving,
        )
        .await;
    if let ResolvedCatalogMutation::KnownCommitted(
        completed @ CompletedCatalogMutation {
            effect: ExternalMutationEffect::Applied,
            ..
        },
    ) = observed_catalog_mutation_result(receiving, call)
    {
        return ResolvedCatalogMutation::KnownCommitted(completed);
    }
    result
}

fn resolve_outcome(
    lease: &novarocks_connector_api::connector::ConnectorCatalogMutationSession,
    outcome: ExternalMutationOutcome<ConnectorCatalogMutationReceipt>,
    context: ConnectorRequestContext,
) -> ResolvedCatalogMutation {
    let outcome = match outcome {
        ExternalMutationOutcome::CommitUnknown { failure, evidence } => {
            match lease.reconcile(ConnectorCatalogMutationReconcileRequest {
                evidence: evidence.clone(),
                context,
            }) {
                Ok(ExternalMutationOutcome::KnownUncommitted { .. }) | Err(_) => {
                    return ResolvedCatalogMutation::CommitUnknown { failure, evidence };
                }
                Ok(outcome) => outcome,
            }
        }
        outcome => outcome,
    };
    resolved_catalog_mutation_outcome(outcome)
}

fn resolved_catalog_mutation_outcome(
    outcome: ExternalMutationOutcome<ConnectorCatalogMutationReceipt>,
) -> ResolvedCatalogMutation {
    match outcome {
        ExternalMutationOutcome::KnownCommitted {
            finalization,
            cleanup,
            effect,
            ..
        } => ResolvedCatalogMutation::KnownCommitted(CompletedCatalogMutation {
            effect,
            finalization,
            cleanup,
        }),
        ExternalMutationOutcome::KnownUncommitted { failure, cleanup } => {
            ResolvedCatalogMutation::KnownUncommitted { failure, cleanup }
        }
        ExternalMutationOutcome::CommitUnknown { failure, evidence } => {
            ResolvedCatalogMutation::CommitUnknown { failure, evidence }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use bytes::Bytes;
    use novarocks_connector_api::connector::{
        ConnectorCatalogMutation, ConnectorCatalogMutationReceipt,
        ConnectorCatalogMutationReconcileRequest, ConnectorCatalogMutationRequest,
        ConnectorCatalogMutationResolver, ConnectorMutationFailure, ConnectorMutationFailureKind,
        ConnectorRequestContext, ExternalMutationEffect, ExternalMutationEvidence,
        ExternalMutationFinalization, ExternalMutationOutcome,
    };
    use novarocks_connector_types::CreatePolicy;
    use novarocks_connector_types::{
        CatalogConnectorBinding, CatalogName, ConnectorControlRuntimeId, ConnectorError,
        ConnectorName, LocalConnectorBindingEpoch,
    };
    use novarocks_query::api::StatementExternalEffectDisposition;

    use super::*;

    struct UnknownMutation {
        descriptor: CatalogConnectorBinding,
        incarnation: LocalConnectorBindingEpoch,
        negative_reconciliation: bool,
    }

    impl ConnectorCatalogMutation for UnknownMutation {
        fn descriptor(&self) -> &CatalogConnectorBinding {
            &self.descriptor
        }
        fn incarnation(&self) -> LocalConnectorBindingEpoch {
            self.incarnation
        }
        fn execute(
            &self,
            request: ConnectorCatalogMutationRequest,
        ) -> Result<ExternalMutationOutcome<ConnectorCatalogMutationReceipt>, ConnectorError>
        {
            Ok(ExternalMutationOutcome::CommitUnknown {
                failure: ConnectorMutationFailure::new(
                    ConnectorMutationFailureKind::Unavailable,
                    "response lost",
                ),
                evidence: ExternalMutationEvidence::try_new(
                    1,
                    self.descriptor.clone(),
                    self.incarnation,
                    request.operation_id,
                    request.operation.kind(),
                    Bytes::from_static(b"test"),
                )?,
            })
        }
        fn reconcile(
            &self,
            request: ConnectorCatalogMutationReconcileRequest,
        ) -> Result<ExternalMutationOutcome<ConnectorCatalogMutationReceipt>, ConnectorError>
        {
            if self.negative_reconciliation {
                return Ok(ExternalMutationOutcome::KnownUncommitted {
                    failure: ConnectorMutationFailure::new(
                        ConnectorMutationFailureKind::Conflict,
                        "ref does not currently match",
                    ),
                    cleanup: ExternalMutationFinalization::Complete,
                });
            }
            Ok(ExternalMutationOutcome::KnownCommitted {
                cleanup: novarocks_connector_api::connector::ExternalMutationFinalization::Complete,
                effect: ExternalMutationEffect::Applied,
                receipt: ConnectorCatalogMutationReceipt::try_new(
                    self.descriptor.clone(),
                    self.incarnation,
                    request.evidence.operation_id(),
                    request.evidence.operation_kind(),
                    None,
                )?,
                finalization: ExternalMutationFinalization::Complete,
            })
        }
    }

    struct Resolver(Arc<UnknownMutation>);
    impl ConnectorCatalogMutationResolver for Resolver {
        fn acquire_current_mutation(
            &self,
            _catalog_name: &CatalogName,
        ) -> Result<
            novarocks_connector_api::connector::ConnectorCatalogMutationSession,
            ConnectorError,
        > {
            novarocks_connector_api::connector::ConnectorCatalogMutationSession::new(
                self.0.descriptor.clone(),
                ConnectorControlRuntimeId::from_bytes([1; 16]),
                self.0.incarnation,
                self.0.clone(),
                || {},
            )
        }

        fn acquire_exact_mutation(
            &self,
            _control_runtime_id: ConnectorControlRuntimeId,
        ) -> Result<
            novarocks_connector_api::connector::ConnectorCatalogMutationSession,
            ConnectorError,
        > {
            unreachable!()
        }
    }

    struct MissingResolver;
    impl ConnectorCatalogMutationResolver for MissingResolver {
        fn acquire_current_mutation(
            &self,
            _catalog_name: &CatalogName,
        ) -> Result<
            novarocks_connector_api::connector::ConnectorCatalogMutationSession,
            ConnectorError,
        > {
            Err(ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::Unsupported,
                "mutation capability is unavailable",
            ))
        }

        fn acquire_exact_mutation(
            &self,
            _control_runtime_id: ConnectorControlRuntimeId,
        ) -> Result<
            novarocks_connector_api::connector::ConnectorCatalogMutationSession,
            ConnectorError,
        > {
            unreachable!()
        }
    }

    struct OuterErrorMutation {
        descriptor: CatalogConnectorBinding,
        incarnation: LocalConnectorBindingEpoch,
    }

    impl ConnectorCatalogMutation for OuterErrorMutation {
        fn descriptor(&self) -> &CatalogConnectorBinding {
            &self.descriptor
        }
        fn incarnation(&self) -> LocalConnectorBindingEpoch {
            self.incarnation
        }
        fn execute(
            &self,
            _request: ConnectorCatalogMutationRequest,
        ) -> Result<ExternalMutationOutcome<ConnectorCatalogMutationReceipt>, ConnectorError>
        {
            Err(ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::Internal,
                "connector violated its outcome contract",
            ))
        }
        fn reconcile(
            &self,
            _request: ConnectorCatalogMutationReconcileRequest,
        ) -> Result<ExternalMutationOutcome<ConnectorCatalogMutationReceipt>, ConnectorError>
        {
            unreachable!("execute must fail before reconcile")
        }
    }

    struct OuterErrorResolver(Arc<OuterErrorMutation>);
    impl ConnectorCatalogMutationResolver for OuterErrorResolver {
        fn acquire_current_mutation(
            &self,
            _catalog_name: &CatalogName,
        ) -> Result<
            novarocks_connector_api::connector::ConnectorCatalogMutationSession,
            ConnectorError,
        > {
            novarocks_connector_api::connector::ConnectorCatalogMutationSession::new(
                self.0.descriptor.clone(),
                ConnectorControlRuntimeId::from_bytes([2; 16]),
                self.0.incarnation,
                self.0.clone(),
                || {},
            )
        }

        fn acquire_exact_mutation(
            &self,
            _control_runtime_id: ConnectorControlRuntimeId,
        ) -> Result<
            novarocks_connector_api::connector::ConnectorCatalogMutationSession,
            ConnectorError,
        > {
            unreachable!()
        }
    }

    fn create_namespace_operation(catalog_name: CatalogName) -> ConnectorCatalogMutationOperation {
        ConnectorCatalogMutationOperation::CreateNamespace {
            properties: Vec::new(),
            namespace: novarocks_connector_types::ConnectorNamespaceIdentity {
                catalog_name,
                namespace: Arc::from("db"),
            },
            policy: CreatePolicy::FailIfExists,
        }
    }

    fn test_context() -> ConnectorRequestContext {
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(1),
            novarocks_resource_api::stop::StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .expect("context")
    }

    #[test]
    fn drop_namespace_projects_non_empty_without_replacing_connector_diagnostics() {
        use novarocks_failure_types::connector_reason::DDL_SCHEMA_NOT_EMPTY;
        let failure = ConnectorMutationFailure::new(
            ConnectorMutationFailureKind::NamespaceNotEmpty,
            "REST catalog rejected the request with HTTP 409",
        );
        let cleanup = ExternalMutationFinalization::Failed(ConnectorMutationFailure::new(
            ConnectorMutationFailureKind::Unavailable,
            "original cleanup",
        ));
        let command = present_drop_namespace_result(
            "db",
            ResolvedCatalogMutation::KnownUncommitted {
                failure: failure.clone(),
                cleanup: cleanup.clone(),
            },
        )
        .unwrap_err();
        let cause = command.failure_cause().unwrap();
        assert_eq!(cause.failure_fact().reason(), DDL_SCHEMA_NOT_EMPTY);
        assert_eq!(cause.detail(), "Cannot drop non-empty schema 'db'");
        assert_eq!(
            command.external_effect_disposition(),
            Some(StatementExternalEffectDisposition::KnownUncommitted)
        );
        assert!(matches!(
            &cause.downcast_ref::<CatalogMutationCommandFailure>().unwrap().outcome,
            ResolvedCatalogMutation::KnownUncommitted { failure: original, cleanup: saved }
                if original == &failure && saved == &cleanup
        ));
        assert_original_command_reaches_product_route(&command);

        for kind in [
            ConnectorMutationFailureKind::Conflict,
            ConnectorMutationFailureKind::Unauthenticated,
            ConnectorMutationFailureKind::PermissionDenied,
        ] {
            let failure = ConnectorMutationFailure::new(kind, "Original catalog rejection");
            let command = present_drop_namespace_result(
                "db",
                ResolvedCatalogMutation::KnownUncommitted {
                    failure: failure.clone(),
                    cleanup: ExternalMutationFinalization::Complete,
                },
            )
            .unwrap_err();
            let cause = command.failure_cause().unwrap();
            assert_ne!(cause.failure_fact().reason(), DDL_SCHEMA_NOT_EMPTY);
            assert_eq!(cause.detail(), failure.to_string());
            assert!(matches!(
                &cause.downcast_ref::<CatalogMutationCommandFailure>().unwrap().outcome,
                ResolvedCatalogMutation::KnownUncommitted { failure: observed, .. }
                    if observed == &failure
            ));
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum NamespaceReconciliation {
        DefiniteRejection,
        Applied,
        StillUnknown,
        Rejected,
        Failed,
    }

    struct AsyncNamespaceMutation {
        descriptor: CatalogConnectorBinding,
        incarnation: LocalConnectorBindingEpoch,
        mode: NamespaceReconciliation,
        execute_calls: std::sync::atomic::AtomicUsize,
        reconciliations: std::sync::atomic::AtomicUsize,
    }

    type Outcome = ExternalMutationOutcome<ConnectorCatalogMutationReceipt>;
    type ConnectorFuture<'a> = std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Outcome, ConnectorError>> + Send + 'a>,
    >;

    impl ConnectorCatalogMutation for AsyncNamespaceMutation {
        fn descriptor(&self) -> &CatalogConnectorBinding {
            &self.descriptor
        }
        fn incarnation(&self) -> LocalConnectorBindingEpoch {
            self.incarnation
        }
        fn execute(&self, _: ConnectorCatalogMutationRequest) -> Result<Outcome, ConnectorError> {
            unreachable!("DROP uses original asynchronous execute")
        }
        fn reconcile(
            &self,
            _: ConnectorCatalogMutationReconcileRequest,
        ) -> Result<Outcome, ConnectorError> {
            unreachable!("DROP uses the asynchronous reconciliation only")
        }
        fn execute_async<'a>(
            &'a self,
            request: ConnectorCatalogMutationRequest,
            _: &'a ConnectorCatalogMutationReceiving,
        ) -> ConnectorFuture<'a> {
            use std::sync::atomic::Ordering;
            Box::pin(async move {
                self.execute_calls.fetch_add(1, Ordering::SeqCst);
                if matches!(self.mode, NamespaceReconciliation::DefiniteRejection) {
                    return Ok(Outcome::KnownUncommitted {
                        failure: ConnectorMutationFailure::new(
                            ConnectorMutationFailureKind::NamespaceNotEmpty,
                            "Original refusal",
                        ),
                        cleanup: ExternalMutationFinalization::Complete,
                    });
                }
                Ok(Outcome::CommitUnknown {
                    failure: ConnectorMutationFailure::new(
                        ConnectorMutationFailureKind::Unavailable,
                        "Original response lost",
                    ),
                    evidence: ExternalMutationEvidence::try_new(
                        1,
                        self.descriptor.clone(),
                        self.incarnation,
                        request.operation_id,
                        request.operation.kind(),
                        Bytes::from_static(b"original namespace proof"),
                    )?,
                })
            })
        }

        fn reconcile_async<'a>(
            &'a self,
            request: ConnectorCatalogMutationReconcileRequest,
            _: &'a ConnectorCatalogMutationReceiving,
        ) -> ConnectorFuture<'a> {
            use std::sync::atomic::Ordering;
            Box::pin(async move {
                self.reconciliations.fetch_add(1, Ordering::SeqCst);
                let diagnostic = ConnectorMutationFailure::new(
                    ConnectorMutationFailureKind::Unavailable,
                    "Reconciliation diagnosis",
                );
                match self.mode {
                    NamespaceReconciliation::DefiniteRejection => {
                        panic!("A definitive refusal never allows reconciliation")
                    }
                    NamespaceReconciliation::Applied => Ok(Outcome::KnownCommitted {
                        effect: ExternalMutationEffect::Applied,
                        receipt: ConnectorCatalogMutationReceipt::try_new(
                            self.descriptor.clone(),
                            self.incarnation,
                            request.evidence.operation_id(),
                            request.evidence.operation_kind(),
                            None,
                        )?,
                        finalization: ExternalMutationFinalization::Failed(diagnostic),
                        cleanup: ExternalMutationFinalization::Complete,
                    }),
                    NamespaceReconciliation::StillUnknown => Ok(Outcome::CommitUnknown {
                        failure: diagnostic,
                        evidence: request.evidence,
                    }),
                    NamespaceReconciliation::Rejected => Ok(Outcome::KnownUncommitted {
                        failure: diagnostic,
                        cleanup: ExternalMutationFinalization::Complete,
                    }),
                    NamespaceReconciliation::Failed => Err(ConnectorError::new(
                        ConnectorErrorKind::Cancelled,
                        "Reconciliation was cancelled",
                    )),
                }
            })
        }
    }

    #[tokio::test]
    async fn namespace_drop_reconciles_once_only_after_validated_unknown() {
        use novarocks_connector_types::ConnectorNamespaceIdentity;
        use novarocks_connector_types::DropPolicy;
        use std::sync::atomic::Ordering;
        for mode in [
            NamespaceReconciliation::DefiniteRejection,
            NamespaceReconciliation::Applied,
            NamespaceReconciliation::StillUnknown,
            NamespaceReconciliation::Rejected,
            NamespaceReconciliation::Failed,
        ] {
            let catalog_name = CatalogName::parse("ice").unwrap();
            let connector = Arc::new(AsyncNamespaceMutation {
                descriptor: CatalogConnectorBinding {
                    catalog_name: catalog_name.clone(),
                    connector_name: ConnectorName::parse("iceberg").unwrap(),
                },
                incarnation: LocalConnectorBindingEpoch::from_bytes([7; 16]),
                mode,
                execute_calls: Default::default(),
                reconciliations: Default::default(),
            });
            let lease = ConnectorCatalogMutationSession::new(
                connector.descriptor.clone(),
                ConnectorControlRuntimeId::from_bytes([1; 16]),
                connector.incarnation,
                connector.clone(),
                || {},
            )
            .unwrap();
            let original = lease.operation_request(
                novarocks_connector_types::testkit::connector_mutation_operation_id(),
                ConnectorCatalogMutationOperation::DropNamespace {
                    cascade: false,
                    namespace: ConnectorNamespaceIdentity {
                        catalog_name,
                        namespace: "db".into(),
                    },
                    policy: DropPolicy::FailIfMissing,
                },
                test_context(),
            );
            let execute = ConnectorCatalogMutationReceiving::new();
            let execute_call = lease.execute_async_in(original.clone(), &execute).await;
            let original_result = observed_catalog_mutation_result(&execute, execute_call);
            let reconcile = ConnectorCatalogMutationReceiving::new();
            let result = reconcile_catalog_mutation_once_async_in(
                &lease,
                &original,
                original_result,
                &reconcile,
            )
            .await;
            let second = reconcile.observation();
            let reconciles = !matches!(mode, NamespaceReconciliation::DefiniteRejection);
            assert_eq!(connector.execute_calls.load(Ordering::SeqCst), 1);
            assert_eq!(
                connector.reconciliations.load(Ordering::SeqCst),
                usize::from(reconciles)
            );
            assert_eq!(second.connector_call_exited(), reconciles);
            assert!(!reconcile.foreign_exit_unproven());
            let first = execute.observation();
            assert!(first.connector_call_exited());
            assert!(!execute.foreign_exit_unproven());
            match (mode, result) {
                (
                    NamespaceReconciliation::DefiniteRejection,
                    ResolvedCatalogMutation::KnownUncommitted { failure, .. },
                ) => {
                    assert_eq!(
                        failure.kind(),
                        ConnectorMutationFailureKind::NamespaceNotEmpty
                    );
                }
                (
                    NamespaceReconciliation::Applied,
                    ResolvedCatalogMutation::KnownCommitted(completed),
                ) => {
                    assert_eq!(completed.effect, ExternalMutationEffect::Applied);
                    assert!(matches!(completed.finalization,
                        ExternalMutationFinalization::Failed(failure) if failure.message() == "Reconciliation diagnosis"));
                    assert_eq!(completed.cleanup, ExternalMutationFinalization::Complete);
                }
                (_, ResolvedCatalogMutation::CommitUnknown { failure, evidence }) => {
                    assert!(matches!(first.validated_outcome(),
                        Some(Ok(Outcome::CommitUnknown { evidence: original, failure: original_failure }))
                            if original == &evidence && original_failure == &failure));
                }
                (mode, unexpected) => panic!("Unexpected {mode:?} outcome: {unexpected:?}"),
            }
        }
    }

    #[test]
    fn result_presentation_preserves_finalization_cleanup_unknown_and_contract_errors() {
        let descriptor = CatalogConnectorBinding {
            connector_name: ConnectorName::parse("iceberg").unwrap(),
            catalog_name: CatalogName::parse("catalog").unwrap(),
        };
        let incarnation = LocalConnectorBindingEpoch::from_bytes([1; 16]);
        let operation_id = novarocks_connector_types::testkit::connector_mutation_operation_id();
        let operation = create_namespace_operation(descriptor.catalog_name.clone());
        let failure = ConnectorMutationFailure::new(
            ConnectorMutationFailureKind::Unavailable,
            "publication failed",
        );
        let cleanup_failure =
            ConnectorMutationFailure::new(ConnectorMutationFailureKind::Internal, "cleanup failed");
        let finalization = ExternalMutationFinalization::Failed(cleanup_failure.clone());
        let committed = present_catalog_mutation_result(ResolvedCatalogMutation::KnownCommitted(
            CompletedCatalogMutation {
                effect: ExternalMutationEffect::Applied,
                cleanup: ExternalMutationFinalization::Complete,
                finalization: finalization.clone(),
            },
        ))
        .unwrap_err();
        assert_eq!(
            committed,
            EngineError::commit_known_committed_finalize_failed(cleanup_failure.to_string())
                .to_string()
        );
        let uncommitted =
            present_catalog_mutation_result(ResolvedCatalogMutation::KnownUncommitted {
                failure: failure.clone(),
                cleanup: finalization,
            })
            .unwrap_err();
        assert_eq!(
            uncommitted,
            EngineError::commit_known_uncommitted(format!(
                "{failure}; artifact cleanup failed: {cleanup_failure}"
            ))
            .to_string()
        );
        let evidence = ExternalMutationEvidence::try_new(
            1,
            descriptor,
            incarnation,
            operation_id,
            operation.kind(),
            Bytes::from_static(b"unknown"),
        )
        .unwrap();
        let unknown = present_catalog_mutation_result(ResolvedCatalogMutation::CommitUnknown {
            failure: failure.clone(),
            evidence,
        })
        .unwrap_err();
        assert_eq!(unknown, "[CommitUnknown] Unavailable: publication failed");
        assert!(!uncommitted.contains("[CommitUnknown]"));
        assert!(!committed.contains("[CommitUnknown]"));
        for send_state in [
            MutationSendState::ConfirmedNotSent,
            MutationSendState::PossiblySent,
        ] {
            let error = ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
                "original contract failure",
            );
            let expected = error.to_string();
            assert_eq!(
                present_catalog_mutation_result(ResolvedCatalogMutation::ContractFailure {
                    error,
                    send_state
                })
                .unwrap_err(),
                expected
            );
        }
    }

    #[test]
    fn classified_object_failure_retains_the_mutation_and_connector_source() {
        use novarocks_connector_types::ConnectorErrorKind;
        use novarocks_connector_types::ConnectorObjectKind;
        use std::error::Error;

        let source = ConnectorError::new(ConnectorErrorKind::InvalidRequest, "original source");
        let unclassified = ConnectorMutationFailure::new(
            ConnectorMutationFailureKind::AlreadyExists,
            "original name collision",
        );
        let failure = unclassified
            .clone()
            .with_connector_source(source.clone())
            .with_existing_object(ConnectorObjectKind::View);
        assert_eq!(
            failure,
            unclassified
                .with_existing_object(ConnectorObjectKind::View)
                .with_connector_source(source.clone())
        );
        let command =
            present_catalog_mutation_command_result(ResolvedCatalogMutation::KnownUncommitted {
                failure,
                cleanup: ExternalMutationFinalization::Complete,
            })
            .unwrap_err();
        let mutation = command
            .failure_cause()
            .unwrap()
            .source()
            .unwrap()
            .source()
            .unwrap()
            .downcast_ref::<ConnectorMutationFailure>()
            .unwrap();
        assert_eq!(mutation.existing_object(), Some(&ConnectorObjectKind::View));
        assert_eq!(mutation.connector_source(), Some(&source));
        assert_eq!(
            command.execution_failure().unwrap().fact(),
            source.failure_fact()
        );
    }

    #[test]
    fn command_presentation_retains_original_already_exists_and_cleanup_without_parsing() {
        let original = ConnectorMutationFailure::new(
            ConnectorMutationFailureKind::AlreadyExists,
            "opaque connector detail",
        );
        let cleanup = ExternalMutationFinalization::Failed(ConnectorMutationFailure::new(
            ConnectorMutationFailureKind::Internal,
            "original cleanup failure",
        ));
        let command =
            present_catalog_mutation_command_result(ResolvedCatalogMutation::KnownUncommitted {
                failure: original.clone(),
                cleanup: cleanup.clone(),
            })
            .unwrap_err();
        assert_eq!(
            command.execution_failure().unwrap().fact(),
            original.failure_fact()
        );
        assert_eq!(
            command.external_effect_disposition(),
            Some(StatementExternalEffectDisposition::KnownUncommitted)
        );
        let cause = command.failure_cause().unwrap().clone();
        let custody = cause
            .downcast_ref::<CatalogMutationCommandFailure>()
            .unwrap();
        let ResolvedCatalogMutation::KnownUncommitted {
            failure,
            cleanup: retained,
        } = &custody.outcome
        else {
            panic!("original noncommit source and cleanup must remain together");
        };
        assert_eq!(failure, &original);
        assert_eq!(retained, &cleanup);
        assert!(
            command
                .to_string()
                .contains("artifact cleanup failed: Internal: original cleanup failure")
        );
        let service = novarocks_query::command_result::product_command_service_error(command);
        assert_eq!(service.failure_cause(), Some(&cause));
        assert_eq!(
            service.execution_failure().unwrap().fact(),
            original.failure_fact()
        );
        assert_eq!(
            service.external_effect_disposition(),
            Some(StatementExternalEffectDisposition::KnownUncommitted)
        );
        assert!(!service.message().contains("do_not_retry=true"));
    }

    #[test]
    fn command_presentation_preserves_public_location_refusal() {
        use novarocks_connector_types::ConnectorErrorKind;
        use novarocks_failure_types::{FailureClass, connector_reason::ICEBERG_FILESYSTEM_ERROR};

        const DETAIL: &str = "Cannot create a table on a non-empty location: s3://warehouse/table";

        #[derive(Debug)]
        struct LocationRefusal;

        impl fmt::Display for LocationRefusal {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str(DETAIL)
            }
        }

        impl std::error::Error for LocationRefusal {}

        impl FailureProjection for LocationRefusal {
            fn failure_fact(&self) -> FailureFact {
                FailureFact::new(FailureClass::Dependency, ICEBERG_FILESYSTEM_ERROR)
            }
        }

        let source = ConnectorError::from_domain(ConnectorErrorKind::Unavailable, LocationRefusal)
            .with_public_failure_detail();
        let failure = ConnectorMutationFailure::from_connector(source);
        let command =
            present_catalog_mutation_command_result(ResolvedCatalogMutation::KnownUncommitted {
                failure,
                cleanup: ExternalMutationFinalization::Complete,
            })
            .unwrap_err();
        let service = novarocks_query::command_result::product_command_service_error(command);

        let diagnostic = service.execution_failure().unwrap();
        assert_eq!(diagnostic.detail().as_str(), DETAIL);
        assert_eq!(diagnostic.fact(), LocationRefusal.failure_fact());
        assert_eq!(
            service.external_effect_disposition(),
            Some(StatementExternalEffectDisposition::KnownUncommitted)
        );
    }

    #[test]
    fn refused_column_defaults_keep_their_two_public_error_names() {
        use novarocks_connector_types::InvalidColumnDefault as Refusal;
        for (refusal, code) in [
            (
                Refusal::Value("too precise".into()),
                "sql.admit.invalid_default_column_value",
            ),
            (
                Refusal::Argument("not finite".into()),
                "sql.analyze.invalid_argument",
            ),
        ] {
            let error = command_error_from_connector(refusal.into_error());
            assert_eq!(error.user_error().unwrap().code().as_str(), code);
        }
    }

    #[test]
    fn command_presentation_keeps_unknown_committed_and_send_effects_independent() {
        let descriptor = CatalogConnectorBinding {
            connector_name: ConnectorName::parse("iceberg").unwrap(),
            catalog_name: CatalogName::parse("catalog").unwrap(),
        };
        let operation = create_namespace_operation(descriptor.catalog_name.clone());
        let evidence = ExternalMutationEvidence::try_new(
            1,
            descriptor,
            LocalConnectorBindingEpoch::from_bytes([1; 16]),
            novarocks_connector_types::testkit::connector_mutation_operation_id(),
            operation.kind(),
            Bytes::from_static(b"original evidence"),
        )
        .unwrap();
        let original = ConnectorMutationFailure::new(
            ConnectorMutationFailureKind::AlreadyExists,
            "opaque unknown source",
        );
        let unknown =
            present_catalog_mutation_command_result(ResolvedCatalogMutation::CommitUnknown {
                failure: original.clone(),
                evidence,
            })
            .unwrap_err();
        assert_eq!(
            unknown.execution_failure().unwrap().fact(),
            original.failure_fact()
        );
        assert_eq!(
            unknown.external_effect_disposition(),
            Some(StatementExternalEffectDisposition::CommitUnknown)
        );
        let service = novarocks_query::command_result::product_command_service_error(unknown);
        assert_eq!(
            service.external_effect_disposition(),
            Some(StatementExternalEffectDisposition::CommitUnknown)
        );
        assert!(service.message().contains("[CommitUnknown]"));
        assert!(
            service
                .message()
                .contains("CommitUnknown do_not_retry=true")
        );

        let failure = ConnectorMutationFailure::new(
            ConnectorMutationFailureKind::Internal,
            "original finalize failure",
        );
        let committed = present_catalog_mutation_command_result(
            ResolvedCatalogMutation::KnownCommitted(CompletedCatalogMutation {
                effect: ExternalMutationEffect::Applied,
                cleanup: ExternalMutationFinalization::Complete,
                finalization: ExternalMutationFinalization::Failed(failure.clone()),
            }),
        )
        .unwrap_err();
        assert_eq!(
            committed.execution_failure().unwrap().fact(),
            failure.failure_fact()
        );
        assert_eq!(
            committed.external_effect_disposition(),
            Some(StatementExternalEffectDisposition::KnownCommitted)
        );
        let service = novarocks_query::command_result::product_command_service_error(committed);
        assert_eq!(
            service.external_effect_disposition(),
            Some(StatementExternalEffectDisposition::KnownCommitted)
        );
        assert!(
            service
                .message()
                .contains("KnownCommitted do_not_retry=true")
        );
        for (send_state, expected) in [
            (
                MutationSendState::ConfirmedNotSent,
                StatementExternalEffectDisposition::KnownUncommitted,
            ),
            (
                MutationSendState::PossiblySent,
                StatementExternalEffectDisposition::CommitUnknown,
            ),
        ] {
            let source = ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::Internal,
                "AlreadyExists: misleading text",
            );
            let command =
                present_catalog_mutation_command_result(ResolvedCatalogMutation::ContractFailure {
                    error: source.clone(),
                    send_state,
                })
                .unwrap_err();
            assert_eq!(
                command.execution_failure().unwrap().fact(),
                source.failure_fact()
            );
            assert_eq!(command.external_effect_disposition(), Some(expected));
        }
    }

    #[test]
    fn unknown_is_reconciled_once_without_replaying_execute() {
        let descriptor = CatalogConnectorBinding {
            connector_name: ConnectorName::parse("iceberg").expect("connector"),
            catalog_name: CatalogName::parse("catalog.analytics").expect("instance"),
        };
        let mutation = Arc::new(UnknownMutation {
            descriptor: descriptor.clone(),
            incarnation: LocalConnectorBindingEpoch::from_bytes([3; 16]),
            negative_reconciliation: false,
        });
        execute_catalog_mutation(
            &Resolver(mutation),
            &descriptor.catalog_name,
            create_namespace_operation(descriptor.catalog_name.clone()),
            test_context(),
        )
        .expect("reconciled committed result");
    }

    #[test]
    fn negative_reconciliation_cannot_erase_the_original_unknown() {
        let descriptor = CatalogConnectorBinding {
            connector_name: ConnectorName::parse("iceberg").unwrap(),
            catalog_name: CatalogName::parse("catalog.analytics").unwrap(),
        };
        let mutation = Arc::new(UnknownMutation {
            descriptor: descriptor.clone(),
            incarnation: LocalConnectorBindingEpoch::from_bytes([3; 16]),
            negative_reconciliation: true,
        });
        let result = resolve_catalog_mutation(
            &Resolver(mutation),
            &descriptor.catalog_name,
            create_namespace_operation(descriptor.catalog_name.clone()),
            test_context(),
        );
        let ResolvedCatalogMutation::CommitUnknown { failure, evidence } = result else {
            panic!("a negative read cannot authorize uncommitted cleanup");
        };
        assert_eq!(failure.message(), "response lost");
        assert_eq!(evidence.connector_payload().as_ref(), b"test");
    }

    #[test]
    fn missing_mutation_lease_proves_no_send() {
        let catalog_name = CatalogName::parse("catalog.analytics").expect("instance");
        let resolution = resolve_catalog_mutation(
            &MissingResolver,
            &catalog_name,
            create_namespace_operation(catalog_name.clone()),
            test_context(),
        );
        assert!(matches!(
            resolution,
            ResolvedCatalogMutation::ContractFailure {
                send_state: MutationSendState::ConfirmedNotSent,
                ..
            }
        ));
    }

    #[test]
    fn outer_execute_contract_failure_is_conservative_about_send() {
        let descriptor = CatalogConnectorBinding {
            connector_name: ConnectorName::parse("iceberg").expect("connector"),
            catalog_name: CatalogName::parse("catalog.analytics").expect("instance"),
        };
        let mutation = Arc::new(OuterErrorMutation {
            descriptor: descriptor.clone(),
            incarnation: LocalConnectorBindingEpoch::from_bytes([7; 16]),
        });
        let denied = resolve_catalog_mutation(
            &OuterErrorResolver(mutation.clone()),
            &descriptor.catalog_name,
            create_namespace_operation(descriptor.catalog_name.clone()),
            test_context().with_statement_publication(None),
        );
        assert!(matches!(
            denied,
            ResolvedCatalogMutation::ContractFailure {
                send_state: MutationSendState::ConfirmedNotSent,
                ..
            }
        ));
        let resolution = resolve_catalog_mutation(
            &OuterErrorResolver(mutation),
            &descriptor.catalog_name,
            create_namespace_operation(descriptor.catalog_name.clone()),
            test_context(),
        );
        assert!(matches!(
            resolution,
            ResolvedCatalogMutation::ContractFailure {
                send_state: MutationSendState::PossiblySent,
                ..
            }
        ));
    }
    fn assert_original_command_reaches_product_route(error: &novarocks_query::api::CommandError) {
        let service = novarocks_query::command_result::product_command_service_error(error.clone());
        assert_eq!(service.failure_cause(), error.failure_cause());
        assert_eq!(
            service.external_effect_disposition(),
            error.external_effect_disposition()
        );
        assert_eq!(
            service.compile_control_error(),
            error.compile_control_error()
        );
        assert_eq!(
            service.execution_failure().unwrap().fact(),
            novarocks_failure_types::FailureProjection::failure_fact(
                error.failure_cause().unwrap()
            )
        );
    }

    #[test]
    fn command_projection_retains_primary_cleanup_and_exact_committed_effect() {
        use novarocks_failure_types::{FailureProjection, SharedFailureCause};
        use novarocks_query::api::StatementExternalEffectDisposition as D;
        let connector = ConnectorError::from_domain(
            novarocks_connector_types::ConnectorErrorKind::ResourceExhausted,
            novarocks_query::statement_error::StatementError::Capacity("original publication"),
        );
        let original = std::error::Error::source(&connector)
            .unwrap()
            .downcast_ref::<SharedFailureCause>()
            .unwrap()
            .clone();
        let failure = ConnectorMutationFailure::from_connector(connector);
        let cleanup_failure = ConnectorMutationFailure::new(
            ConnectorMutationFailureKind::Unavailable,
            "original cleanup",
        );
        for effect in [
            ExternalMutationEffect::Applied,
            ExternalMutationEffect::NoOp,
        ] {
            let error = present_catalog_mutation_command_result(
                ResolvedCatalogMutation::KnownCommitted(CompletedCatalogMutation {
                    effect,
                    finalization: ExternalMutationFinalization::Failed(failure.clone()),
                    cleanup: ExternalMutationFinalization::Failed(cleanup_failure.clone()),
                }),
            )
            .unwrap_err();
            assert_eq!(
                error.external_effect_disposition(),
                match effect {
                    ExternalMutationEffect::Applied => Some(D::KnownCommitted),
                    ExternalMutationEffect::NoOp => None,
                }
            );
            assert_original_command_reaches_product_route(&error);
            if effect == ExternalMutationEffect::NoOp {
                let service =
                    novarocks_query::command_result::product_command_service_error(error.clone());
                assert_eq!(service.external_effect_disposition(), None);
                assert!(service.message().contains(&failure.to_string()));
                assert!(!service.message().contains("KnownCommitted"));
                assert!(!service.message().contains("do_not_retry=true"));
            }
            let custody = error
                .failure_cause()
                .unwrap()
                .downcast_ref::<CatalogMutationCommandFailure>()
                .unwrap();
            assert_eq!(custody.primary, original);
            assert_eq!(custody.failure_fact(), original.failure_fact());
            let ResolvedCatalogMutation::KnownCommitted(completed) = &custody.outcome else {
                panic!("original committed outcome")
            };
            assert_eq!(completed.effect, effect);
            assert!(
                matches!(&completed.cleanup, ExternalMutationFinalization::Failed(saved) if saved == &cleanup_failure)
            );
        }
        let error =
            present_catalog_mutation_command_result(ResolvedCatalogMutation::KnownUncommitted {
                failure,
                cleanup: ExternalMutationFinalization::Failed(cleanup_failure.clone()),
            })
            .unwrap_err();
        assert_eq!(
            error.external_effect_disposition(),
            Some(D::KnownUncommitted)
        );
        assert_original_command_reaches_product_route(&error);
        let custody = error
            .failure_cause()
            .unwrap()
            .downcast_ref::<CatalogMutationCommandFailure>()
            .unwrap();
        assert_eq!(custody.primary, original);
        assert!(
            matches!(&custody.outcome, ResolvedCatalogMutation::KnownUncommitted { cleanup: ExternalMutationFinalization::Failed(saved), .. } if saved == &cleanup_failure)
        );
    }

    #[test]
    fn command_projection_keeps_unknown_evidence_and_connector_call_without_replay() {
        use novarocks_query::api::StatementExternalEffectDisposition as D;
        let descriptor = CatalogConnectorBinding {
            catalog_name: CatalogName::parse("ice").unwrap(),
            connector_name: ConnectorName::parse("iceberg").unwrap(),
        };
        let incarnation = LocalConnectorBindingEpoch::from_bytes([3; 16]);
        let operation = create_namespace_operation(descriptor.catalog_name.clone());
        let evidence = ExternalMutationEvidence::try_new(
            1,
            descriptor,
            incarnation,
            novarocks_connector_types::testkit::connector_mutation_operation_id(),
            operation.kind(),
            Bytes::from_static(b"original unknown proof"),
        )
        .unwrap();
        let error =
            present_catalog_mutation_command_result(ResolvedCatalogMutation::CommitUnknown {
                failure: ConnectorMutationFailure::new(
                    ConnectorMutationFailureKind::Unavailable,
                    "original unknown",
                ),
                evidence: evidence.clone(),
            })
            .unwrap_err();
        assert_eq!(error.external_effect_disposition(), Some(D::CommitUnknown));
        assert_original_command_reaches_product_route(&error);
        let custody = error
            .failure_cause()
            .unwrap()
            .downcast_ref::<CatalogMutationCommandFailure>()
            .unwrap();
        assert!(
            matches!(&custody.outcome, ResolvedCatalogMutation::CommitUnknown { evidence: saved, .. } if saved == &evidence)
        );
        for (send_state, expected) in [
            (
                MutationSendState::ConfirmedNotSent,
                Some(D::KnownUncommitted),
            ),
            (MutationSendState::PossiblySent, Some(D::CommitUnknown)),
        ] {
            let original = novarocks_failure_types::SharedFailureCause::new(
                novarocks_scalar_types::CompileControlError::Cancelled,
            );
            let error =
                present_catalog_mutation_command_result(ResolvedCatalogMutation::ContractFailure {
                    error: ConnectorError::compile_interruption(
                        novarocks_scalar_types::CompileControlError::Source(original.clone()),
                    ),
                    send_state,
                })
                .unwrap_err();
            assert_eq!(error.external_effect_disposition(), expected);
            assert_original_command_reaches_product_route(&error);
            let custody = error
                .failure_cause()
                .unwrap()
                .downcast_ref::<CatalogMutationCommandFailure>()
                .unwrap();
            assert!(
                matches!(&custody.outcome, ResolvedCatalogMutation::ContractFailure { send_state: saved, .. } if saved == &send_state)
            );
            assert!(error.compile_control_error().is_some());
        }
    }
    #[test]
    fn property_marker_retains_complete_uncommitted_outcome_and_late_effect_through_service() {
        use novarocks_connector_types::{ConnectorErrorKind, InvalidTableProperty};
        let original = ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "actual property value rejected",
        );
        let marked = InvalidTableProperty::from_property_error(original.clone());
        assert_eq!(
            InvalidTableProperty::from_connector_error(&marked)
                .unwrap()
                .source_error(),
            &original
        );
        let original_property_cause = std::error::Error::source(&marked)
            .unwrap()
            .downcast_ref::<novarocks_failure_types::SharedFailureCause>()
            .unwrap()
            .clone();
        let failure = ConnectorMutationFailure::from_connector(marked.clone());
        let cleanup = ExternalMutationFinalization::Failed(ConnectorMutationFailure::new(
            ConnectorMutationFailureKind::Internal,
            "original artifact cleanup",
        ));
        let command =
            present_catalog_mutation_command_result(ResolvedCatalogMutation::KnownUncommitted {
                failure,
                cleanup: cleanup.clone(),
            })
            .unwrap_err();
        assert_eq!(
            command.user_error().unwrap().code().as_str(),
            "sql.admit.invalid_table_property"
        );
        assert!(command.user_error().unwrap().location().is_none());
        assert!(command.to_string().contains("original artifact cleanup"));
        let cause = command.failure_cause().unwrap().clone();
        let custody = cause
            .downcast_ref::<CatalogMutationCommandFailure>()
            .unwrap();
        assert!(
            custody
                .primary
                .downcast_ref::<InvalidTableProperty>()
                .is_some()
        );
        assert_eq!(custody.primary, original_property_cause);
        let ResolvedCatalogMutation::KnownUncommitted {
            failure,
            cleanup: retained,
        } = &custody.outcome
        else {
            panic!("retain actual outcome")
        };
        assert_eq!(retained, &cleanup);
        assert_eq!(failure.connector_source(), Some(&marked));
        assert_eq!(cause.failure_fact(), original.failure_fact());
        assert_eq!(
            command.external_effect_disposition(),
            Some(StatementExternalEffectDisposition::KnownUncommitted)
        );
        // Late accumulated effects remain independent of the property descriptor.
        let service = novarocks_query::command_result::product_command_service_error(
            command.with_external_effect_disposition(Some(
                StatementExternalEffectDisposition::KnownCommitted,
            )),
        );
        assert_eq!(service.failure_cause(), Some(&cause));
        assert_eq!(
            service.user_error().unwrap().code().as_str(),
            "sql.admit.invalid_table_property"
        );
        assert_eq!(
            service.external_effect_disposition(),
            Some(StatementExternalEffectDisposition::KnownCommitted)
        );
        assert!(
            service
                .diagnostic_with_external_effect(None)
                .to_string()
                .contains("do_not_retry=true")
        );
    }

    #[test]
    fn ordinary_schema_control_capability_and_internal_causes_keep_original_projection() {
        use novarocks_connector_types::{ConnectorErrorKind, InvalidTableProperty};
        for original in [
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "build original schema failed",
            ),
            ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "original schema capability",
            ),
            ConnectorError::new(ConnectorErrorKind::Internal, "original invariant"),
            ConnectorError::compile_interruption(
                novarocks_scalar_types::CompileControlError::Cancelled,
            ),
        ] {
            let failure = ConnectorMutationFailure::from_connector(original.clone());
            let command = present_catalog_mutation_command_result(
                ResolvedCatalogMutation::KnownUncommitted {
                    failure,
                    cleanup: ExternalMutationFinalization::Complete,
                },
            )
            .unwrap_err();
            assert!(InvalidTableProperty::from_connector_error(&original).is_none());
            assert!(command.user_error().is_none());
            let service = novarocks_query::command_result::product_command_service_error(command);
            assert_eq!(
                service.execution_failure().unwrap().fact(),
                original.failure_fact()
            );
            assert_ne!(
                service.user_error().unwrap().code().as_str(),
                "sql.admit.invalid_table_property"
            );
        }
    }
}
