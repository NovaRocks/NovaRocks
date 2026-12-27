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

//! Execute the accepted metadata deletion in a governed Connector job.

use std::sync::{Arc, Mutex};

use novarocks_connector_api::connector::{
    ConnectorOperationControl, ConnectorProcessLocalPayload, ConnectorRequestContext,
    ExternalMutationFinalization,
};
use novarocks_connector_types::ConnectorDeleteCondition;
use novarocks_connector_types::{
    ConnectorError, ConnectorMutationOperationId, LakePublicationDisposition,
};
use novarocks_failure_types::SharedFailureCause;
use novarocks_query::session_control::StatementCommandCompletion;
use novarocks_query::session_error::QueryServiceError;

use crate::attempt::{
    DmlPublicationAdjudication, DmlPublicationAdjudicationOutcome, DmlPublicationAttempt,
    DmlPublicationFinalization,
};
use crate::data_mutation::{
    DataMutationIntent, DataMutationSendState, DataMutationSession, KnownUncommittedDataMutation,
    ResolvedDataMutation,
};
use crate::kernel::DmlExecutionKernel;
use crate::write_target::ConnectorWriteTargetBinding;

pub(crate) struct DeleteCommitInput {
    pub(crate) branch: Option<String>,
    pub(crate) kernel: DmlExecutionKernel,
    pub(crate) target: ConnectorWriteTargetBinding,
    pub(crate) context: ConnectorRequestContext,
    pub(crate) condition: ConnectorDeleteCondition,
    pub(crate) payload: Option<ConnectorProcessLocalPayload>,
    pub(crate) operation: ConnectorMutationOperationId,
    pub(crate) attempt: Arc<Mutex<DmlPublicationAttempt>>,
}

impl DeleteCommitInput {
    pub fn run(
        original: &mut Self,
    ) -> Option<Result<StatementCommandCompletion, QueryServiceError>> {
        Some(original.execute())
    }

    fn execute(&mut self) -> Result<StatementCommandCompletion, QueryServiceError> {
        let resolved = self
            .context
            .check_active()
            .and_then(|()| {
                self.kernel
                    .connector_control()
                    .acquire_exact_data_mutation(self.target.planning_pin().control_runtime_id())
            })
            .map_err(|error| ResolvedDataMutation::KnownUncommitted {
                failure: KnownUncommittedDataMutation::Planning(error),
                cleanup: ExternalMutationFinalization::Complete,
            })
            .and_then(|lease| {
                DataMutationSession::plan_on_session(
                    lease,
                    self.operation,
                    self.target.identity().clone(),
                    match &self.branch {
                        Some(branch) => DataMutationIntent::truncate(branch.as_str()),
                        None => DataMutationIntent::DeleteByCondition {
                            original_table: self.target.handle().clone(),
                            condition: self.condition,
                            process_local: self.payload.take(),
                        },
                    },
                    self.context.clone(),
                )
            });
        let mut session = match resolved {
            Ok(session) => session,
            Err(outcome) => return self.finish(outcome, None),
        };
        if let Err(error) = self.context.check_active() {
            return self.finish(
                ResolvedDataMutation::KnownUncommitted {
                    failure: KnownUncommittedDataMutation::Planning(error),
                    cleanup: ExternalMutationFinalization::Complete,
                },
                None,
            );
        }
        self.attempt
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .mark_publication_possible()
            .map_err(|error| crate::actions::internal_error(error.to_string()))?;
        let result = session.execute_once();
        match result {
            ResolvedDataMutation::CommitUnknown { .. } => {
                let adjudication = self
                    .attempt
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner())
                    .begin_adjudication()
                    .map_err(|error| crate::actions::internal_error(error.to_string()))?;
                self.finish(session.adjudicate_once(), Some(adjudication))
            }
            other => self.finish(other, None),
        }
    }

    fn finish(
        &self,
        outcome: ResolvedDataMutation,
        adjudication: Option<DmlPublicationAdjudication>,
    ) -> Result<StatementCommandCompletion, QueryServiceError> {
        let (disposition, finalization, result) = match outcome {
            ResolvedDataMutation::KnownCommitted(completed) => {
                let (finalization, result) = match completed.finalization {
                    ExternalMutationFinalization::Complete => (
                        DmlPublicationFinalization::Succeeded,
                        Ok(completed.receipt.deleted_rows().map_or_else(
                            StatementCommandCompletion::no_count,
                            StatementCommandCompletion::new,
                        )),
                    ),
                    ExternalMutationFinalization::Failed(error) => (
                        DmlPublicationFinalization::Failed,
                        Err(QueryServiceError::from_failure_cause(
                            SharedFailureCause::new(error),
                        )),
                    ),
                };
                (
                    LakePublicationDisposition::KnownCommitted,
                    finalization,
                    result,
                )
            }
            ResolvedDataMutation::KnownUncommitted { failure, .. } => (
                LakePublicationDisposition::KnownUncommitted,
                DmlPublicationFinalization::NotApplicable,
                Err(match failure {
                    KnownUncommittedDataMutation::Connector(error) => {
                        QueryServiceError::from_failure_cause(SharedFailureCause::new(error))
                    }
                    KnownUncommittedDataMutation::Planning(error) => connector_error(error),
                }),
            ),
            ResolvedDataMutation::CommitUnknown { failure, .. } => (
                LakePublicationDisposition::CommitUnknown,
                DmlPublicationFinalization::NotApplicable,
                Err(QueryServiceError::from_failure_cause(
                    SharedFailureCause::new(failure),
                )),
            ),
            ResolvedDataMutation::ContractFailure { error, send_state } => (
                match send_state {
                    DataMutationSendState::ConfirmedNotSent => {
                        LakePublicationDisposition::KnownUncommitted
                    }
                    DataMutationSendState::PossiblySent => {
                        LakePublicationDisposition::CommitUnknown
                    }
                },
                DmlPublicationFinalization::NotApplicable,
                Err(connector_error(error)),
            ),
        };
        let mut attempt = self
            .attempt
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let terminal = match adjudication {
            Some(original) => attempt.finish_adjudication(
                original,
                match disposition {
                    LakePublicationDisposition::KnownCommitted => {
                        DmlPublicationAdjudicationOutcome::KnownCommitted
                    }
                    LakePublicationDisposition::KnownUncommitted => {
                        DmlPublicationAdjudicationOutcome::KnownUncommitted
                    }
                    LakePublicationDisposition::CommitUnknown => {
                        DmlPublicationAdjudicationOutcome::CommitUnknown
                    }
                },
                finalization,
            ),
            None => match disposition {
                LakePublicationDisposition::KnownCommitted => {
                    attempt.terminal_known_committed(finalization)
                }
                LakePublicationDisposition::KnownUncommitted => {
                    attempt.terminal_known_uncommitted()
                }
                LakePublicationDisposition::CommitUnknown => attempt.terminal_commit_unknown(),
            },
        }
        .map_err(|error| crate::actions::internal_error(error.to_string()))?;
        result.map_err(|error| {
            error.attach_external_effect_disposition(
                novarocks_query::preparation::request::external_effect_from_lake(
                    terminal.disposition(),
                ),
            )
        })
    }
}

fn connector_error(error: ConnectorError) -> QueryServiceError {
    QueryServiceError::from_failure_cause(SharedFailureCause::new(error))
}
