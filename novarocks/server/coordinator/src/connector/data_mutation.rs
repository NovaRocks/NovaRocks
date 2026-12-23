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

//! Connector-neutral application bridge for one FE-only data mutation.

use crate::connector::schema_creation::CoordinatorSchemaLoad;
use std::fmt;
use std::sync::Arc;

use novarocks_connector_api::connector::{
    ConnectorDataMutationExecuteError, ConnectorDataMutationExecuteRequest,
    ConnectorDataMutationPlan, ConnectorDataMutationReconcileRequest,
    ConnectorDataMutationResolver, ConnectorDataMutationSession, ConnectorMutationFailure,
    ConnectorPayloadRetentionGuard, ConnectorProcessLocalPayload, ConnectorRequestContext,
    ConnectorTableRequest, ConnectorTableResolution, ExternalMutationEffect,
    ExternalMutationEvidence, ExternalMutationFinalization, ExternalMutationOutcome,
};
use novarocks_connector_types::{
    CatalogName, ConnectorError, ConnectorErrorKind, ConnectorMutationOperationId,
    ConnectorTableHandle, ConnectorTableIdentity,
};
use novarocks_connector_types::{
    ConnectorAddFilesFormat, ConnectorAddFilesRecursion, ConnectorDataMutationOperation,
    ConnectorDataMutationPlanFacts, ConnectorDataMutationReceipt, ConnectorDeleteCondition,
    REGISTER_EXISTING_FILES_KIND,
};

/// The statement-level operation before its connector-owned table handle is
/// loaded through the exact-generation metadata capability.
#[derive(Clone, Debug)]
pub enum DataMutationIntent {
    RegisterExistingFiles {
        location: Option<Arc<str>>,
        format: Option<ConnectorAddFilesFormat>,
        recursion: ConnectorAddFilesRecursion,
    },
    DeleteByCondition {
        original_table: ConnectorTableHandle,
        condition: ConnectorDeleteCondition,
        process_local: Option<ConnectorProcessLocalPayload>,
    },
    TruncateMain,
    Truncate {
        target_ref: Arc<str>,
    },
}

impl DataMutationIntent {
    pub fn register_existing_files(
        location: Option<Arc<str>>,
        format: Option<ConnectorAddFilesFormat>,
        recursion: ConnectorAddFilesRecursion,
    ) -> Self {
        Self::RegisterExistingFiles {
            location,
            format,
            recursion,
        }
    }

    pub fn truncate(target_ref: impl Into<Arc<str>>) -> Self {
        Self::Truncate {
            target_ref: target_ref.into(),
        }
    }

    fn into_operation(
        self,
        table: novarocks_connector_types::ConnectorTableHandle,
    ) -> Result<ConnectorDataMutationOperation, ConnectorError> {
        match self {
            Self::RegisterExistingFiles {
                location,
                format,
                recursion,
            } => Ok(ConnectorDataMutationOperation::register_existing_files(
                table, location, format, recursion,
            )),
            Self::DeleteByCondition { condition, .. } => {
                Ok(ConnectorDataMutationOperation::DeleteByCondition { table, condition })
            }
            Self::TruncateMain => Ok(ConnectorDataMutationOperation::truncate_main(table)),
            Self::Truncate { target_ref } => {
                ConnectorDataMutationOperation::truncate(table, target_ref)
            }
        }
    }
}

#[derive(Clone, Debug)]
pub struct CompletedDataMutation {
    #[allow(dead_code)]
    pub effect: ExternalMutationEffect,
    pub receipt: ConnectorDataMutationReceipt,
    pub finalization: ExternalMutationFinalization,
    /// Diagnostic cleanup, independent of necessary business finalization.
    #[expect(
        dead_code,
        reason = "Retains the independent cleanup diagnostic in the committed outcome"
    )]
    pub cleanup: ExternalMutationFinalization,
}

/// A known-uncommitted result can originate either from read-only planning or
/// from an explicit connector outcome. Keeping those sources distinct avoids
/// pretending that a planning `ConnectorError` crossed the send boundary.
#[derive(Clone, Debug)]
pub enum KnownUncommittedDataMutation {
    Planning(ConnectorError),
    Connector(ConnectorMutationFailure),
}

impl fmt::Display for KnownUncommittedDataMutation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Planning(error) => write!(formatter, "{error}"),
            Self::Connector(failure) => write!(formatter, "{failure}"),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DataMutationSendState {
    ConfirmedNotSent,
    PossiblySent,
}

/// Application view after one execute or one explicit reconciliation.
#[derive(Clone, Debug)]
pub enum ResolvedDataMutation {
    KnownCommitted(Box<CompletedDataMutation>),
    KnownUncommitted {
        failure: KnownUncommittedDataMutation,
        cleanup: ExternalMutationFinalization,
    },
    CommitUnknown {
        failure: ConnectorMutationFailure,
        #[allow(dead_code)]
        evidence: ExternalMutationEvidence,
    },
    ContractFailure {
        error: ConnectorError,
        #[allow(dead_code)]
        send_state: DataMutationSendState,
    },
}

/// Plan and execute one operation on one exact-generation lease.
///
/// The operation ID is supplied by the caller. Planning is read-only and any
/// planning error is therefore known uncommitted. Once execute is called, an
/// outer SPI error is conservatively possibly sent. A connector unknown
/// is reconciled once through the retained lease and is never re-executed.
#[cfg(test)]
pub fn resolve_data_mutation(
    resolver: &dyn ConnectorDataMutationResolver,

    catalog_name: &CatalogName,
    operation_id: ConnectorMutationOperationId,
    table: ConnectorTableIdentity,
    intent: DataMutationIntent,
    context: ConnectorRequestContext,
) -> ResolvedDataMutation {
    let mut session = match DataMutationSession::plan(
        resolver,
        catalog_name,
        operation_id,
        table,
        intent,
        context,
    ) {
        Ok(session) => session,
        Err(failure) => return failure,
    };
    let executed = session.execute_once();
    let ResolvedDataMutation::CommitUnknown { evidence, .. } = &executed else {
        return executed;
    };
    session.adjudicate_once(evidence.clone())
}

pub struct DataMutationSession {
    session: ConnectorDataMutationSession,
    facts: ConnectorDataMutationPlanFacts,
    context: ConnectorRequestContext,
    phase: DataMutationSessionPhase,
}

enum DataMutationSessionPhase {
    Planned(ConnectorDataMutationPlan),
    AwaitingAdjudication {
        evidence: Box<ExternalMutationEvidence>,
        failure: ConnectorMutationFailure,
    },
    Terminal,
}

impl DataMutationSession {
    pub fn plan(
        resolver: &dyn ConnectorDataMutationResolver,
        catalog_name: &CatalogName,
        operation_id: ConnectorMutationOperationId,
        table: ConnectorTableIdentity,
        intent: DataMutationIntent,
        context: ConnectorRequestContext,
    ) -> Result<Self, ResolvedDataMutation> {
        if &table.catalog_name != catalog_name {
            return Err(contract_failure(
                ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "connector data mutation table does not belong to the requested instance",
                ),
                DataMutationSendState::ConfirmedNotSent,
            ));
        }
        let session = resolver
            .acquire_current_data_mutation(catalog_name)
            .map_err(|error| contract_failure(error, DataMutationSendState::ConfirmedNotSent))?;
        Self::plan_on_session(session, operation_id, table, intent, context)
    }

    /// Reuse the original data-mutation preparation on a retained generation.
    pub(crate) fn plan_on_session(
        session: ConnectorDataMutationSession,
        operation_id: ConnectorMutationOperationId,
        table: ConnectorTableIdentity,
        intent: DataMutationIntent,
        context: ConnectorRequestContext,
    ) -> Result<Self, ResolvedDataMutation> {
        if session.descriptor().catalog_name != table.catalog_name {
            return Err(contract_failure(
                ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "connector data mutation table does not belong to retained instance",
                ),
                DataMutationSendState::ConfirmedNotSent,
            ));
        }
        let (target, process_local) = match &intent {
            DataMutationIntent::DeleteByCondition {
                original_table,
                process_local,
                ..
            } => (original_table.clone(), process_local.clone()),
            _ => {
                let metadata = session
                    .metadata()
                    .load_coordinator_table(ConnectorTableRequest {
                        table: table.clone(),
                        resolution: ConnectorTableResolution::StrictBaseTable,
                        context: context.clone(),
                    })
                    .map_err(|error| ResolvedDataMutation::KnownUncommitted {
                        failure: KnownUncommittedDataMutation::Planning(error),
                        cleanup: ExternalMutationFinalization::Complete,
                    })?;
                if metadata.identity != table {
                    return Err(contract_failure(
                        ConnectorError::new(
                            ConnectorErrorKind::InvalidRequest,
                            "connector metadata returned a different data mutation table identity",
                        ),
                        DataMutationSendState::ConfirmedNotSent,
                    ));
                }
                (metadata.table, None)
            }
        };
        if target.owner() != &session.descriptor().catalog_name {
            return Err(contract_failure(
                ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "connector metadata returned a table handle for a different exact owner",
                ),
                DataMutationSendState::ConfirmedNotSent,
            ));
        }
        let operation = intent.into_operation(target).map_err(|error| {
            ResolvedDataMutation::KnownUncommitted {
                failure: KnownUncommittedDataMutation::Planning(error),
                cleanup: novarocks_connector_api::connector::ExternalMutationFinalization::Complete,
            }
        })?;
        let plan = session
            .plan_operation_with_process_local(
                operation_id,
                operation,
                process_local,
                context.clone(),
            )
            .map_err(|error| ResolvedDataMutation::KnownUncommitted {
                failure: KnownUncommittedDataMutation::Planning(error),
                cleanup: novarocks_connector_api::connector::ExternalMutationFinalization::Complete,
            })?;
        Ok(Self {
            session,
            facts: plan.facts().clone(),
            context,
            phase: DataMutationSessionPhase::Planned(plan),
        })
    }

    /// Invoke the connector once with the retained plan.
    ///
    /// A commit-unknown outcome is deliberately returned without adjudication.
    /// The caller may make one same-statement, read-only adjudication with the
    /// exact evidence returned here. This session never recreates its lease or
    /// retries execution.
    pub fn execute_once(&mut self) -> ResolvedDataMutation {
        self.execute_once_with_author(None)
    }

    pub(crate) fn execute_registration_once(
        &mut self,
        byte_author: ConnectorPayloadRetentionGuard,
    ) -> ResolvedDataMutation {
        self.execute_once_with_author(Some(byte_author))
    }

    fn execute_once_with_author(
        &mut self,
        byte_author: Option<ConnectorPayloadRetentionGuard>,
    ) -> ResolvedDataMutation {
        let plan = match std::mem::replace(&mut self.phase, DataMutationSessionPhase::Terminal) {
            DataMutationSessionPhase::Planned(plan) => plan,
            previous => {
                self.phase = previous;
                return contract_failure(
                    ConnectorError::new(
                        ConnectorErrorKind::InvalidRequest,
                        "connector data mutation session execute was already attempted",
                    ),
                    DataMutationSendState::ConfirmedNotSent,
                );
            }
        };
        let request = ConnectorDataMutationExecuteRequest::new(plan, self.context.clone());
        let request = match byte_author {
            Some(author) => match request.with_registration_byte_author(author) {
                Ok(request) => request,
                Err(error) => {
                    return contract_failure(error, DataMutationSendState::ConfirmedNotSent);
                }
            },
            None if self.facts.operation_kind() == REGISTER_EXISTING_FILES_KIND => {
                return contract_failure(
                    ConnectorError::new(
                        ConnectorErrorKind::InvalidRequest,
                        "registration is missing the original statement payload byte author",
                    ),
                    DataMutationSendState::ConfirmedNotSent,
                );
            }
            None => request,
        };
        let outcome = match self.session.execute(request) {
            Ok(outcome) => outcome,
            Err(ConnectorDataMutationExecuteError::BeforeProvider(error)) => {
                return contract_failure(error, DataMutationSendState::ConfirmedNotSent);
            }
            Err(ConnectorDataMutationExecuteError::Provider(error)) => {
                return contract_failure(error, DataMutationSendState::PossiblySent);
            }
        };
        self.phase = match &outcome {
            ExternalMutationOutcome::CommitUnknown { evidence, failure } => {
                DataMutationSessionPhase::AwaitingAdjudication {
                    evidence: Box::new(evidence.clone()),
                    failure: failure.clone(),
                }
            }
            _ => DataMutationSessionPhase::Terminal,
        };
        resolve_terminal_outcome(outcome)
    }

    /// Adjudicate one previously returned unknown outcome on the retained exact
    /// lease. The method is intentionally one-shot and has no mutation,
    /// cleanup, or retry branch.
    pub fn adjudicate_once(&mut self, evidence: ExternalMutationEvidence) -> ResolvedDataMutation {
        let DataMutationSessionPhase::AwaitingAdjudication {
            evidence: expected,
            failure: original_failure,
        } = &self.phase
        else {
            return contract_failure(
                ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "connector data mutation session is not awaiting adjudication",
                ),
                DataMutationSendState::ConfirmedNotSent,
            );
        };
        if expected.as_ref() != &evidence {
            return contract_failure(
                ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "connector data mutation evidence does not match the execute outcome",
                ),
                DataMutationSendState::ConfirmedNotSent,
            );
        }
        // Wire carriers validate identity, while the same-statement session
        // retains the original connector owner and its exact journal entry.
        let original_failure = original_failure.clone();
        let original_evidence = expected.as_ref().clone();
        self.phase = DataMutationSessionPhase::Terminal;
        let outcome = ConnectorDataMutationReconcileRequest::try_new(
            &self.facts,
            original_evidence.clone(),
            self.context.clone().after_external_effect(),
        )
        .and_then(|request| self.session.reconcile(request));
        match outcome {
            Ok(committed @ ExternalMutationOutcome::KnownCommitted { .. }) => {
                resolve_terminal_outcome(committed)
            }
            _ => ResolvedDataMutation::CommitUnknown {
                failure: original_failure,
                evidence: original_evidence,
            },
        }
    }
}

fn resolve_terminal_outcome(
    outcome: ExternalMutationOutcome<ConnectorDataMutationReceipt>,
) -> ResolvedDataMutation {
    match outcome {
        ExternalMutationOutcome::KnownCommitted {
            cleanup,
            effect,
            receipt,
            finalization,
        } => {
            if let ExternalMutationFinalization::Failed(error) = &cleanup {
                tracing::warn!(%error, "committed data mutation retains incomplete cleanup");
            }
            ResolvedDataMutation::KnownCommitted(Box::new(CompletedDataMutation {
                effect,
                receipt,
                finalization,
                cleanup,
            }))
        }
        ExternalMutationOutcome::KnownUncommitted { failure, cleanup } => {
            ResolvedDataMutation::KnownUncommitted {
                failure: KnownUncommittedDataMutation::Connector(failure),
                cleanup,
            }
        }
        ExternalMutationOutcome::CommitUnknown { failure, evidence } => {
            ResolvedDataMutation::CommitUnknown { failure, evidence }
        }
    }
}

fn contract_failure(
    error: ConnectorError,
    send_state: DataMutationSendState,
) -> ResolvedDataMutation {
    ResolvedDataMutation::ContractFailure { error, send_state }
}

#[cfg(test)]
mod tests;
