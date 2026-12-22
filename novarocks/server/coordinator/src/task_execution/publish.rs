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

//! Publication of protocol facts to the original statement.

#![cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "The execution writer installs this module at cutover"
    )
)]

use super::{
    diagnostics::{DiagnosticReads, ProfileJob},
    error::TaskExecutionError,
    manifest_projection::ManifestPublications,
    profile_diagnostics::TaskFinalInfoCollector,
    protocol_facts::AttemptProtocolFactsPublisher,
};
use crate::query_execution::logical_binding::OriginalAttemptObservation;
use novarocks_attempt::{
    effect::Publication,
    failure::{
        AttemptFailure, AttemptFailureSite, HostFailureKind, HostFailureRef, HostProjectedFailure,
    },
    input::{ExecutorFact, FinalTaskInfoRef, PublicationApplied},
    publication::DiagnosticPublication,
};
use novarocks_coordination_types::{AttemptActionId, AttemptActivationIdentity};
use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
use novarocks_query::{
    api::{ComputationReadyToken, QueryExecutionError},
    execution_error::{ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason},
    query_control::{StatementExecutionError, StatementExecutionWriter},
};
use std::{num::NonZeroU64, sync::Arc};

#[derive(Debug)]
pub(crate) enum PublicationError {
    MissingProfileObserver,
    MissingOriginalComputationCut,
    ForeignOriginalComputationCut,
    MissingInformation(FinalTaskInfoRef),
    Protocol(Box<TaskExecutionError>),
    Statement(StatementExecutionError),
    Observation(QueryExecutionError),
}

impl std::fmt::Display for PublicationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Protocol(error) => write!(f, "original attempt publication failed: {error}"),
            Self::Statement(error) => write!(f, "original statement publication failed: {error}"),
            Self::Observation(error) => write!(f, "original observation receipt failed: {error}"),
            Self::MissingInformation(reference) => {
                write!(f, "missing final Task information: {reference:?}")
            }
            other => write!(f, "attempt publication invariant failed: {other:?}"),
        }
    }
}

impl std::error::Error for PublicationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Protocol(error) => Some(error.as_ref()),
            Self::Statement(error) => Some(error),
            Self::Observation(error) => Some(error),
            _ => None,
        }
    }
}

impl PublicationError {
    pub(crate) fn preparation_input(&self) -> ExecutionFailureInput {
        match self {
            Self::Protocol(original) => original.preparation_input(),
            Self::Statement(original) => {
                TaskExecutionError::Schedule(original.to_string()).preparation_input()
            }
            _ => ExecutionFailureInput::new(
                QueryFailureReason::PreparationProtocol.failure_fact(),
                SafeDetail::truncating("Attempt publication failed"),
                ExecutionFailureSite::Coordinator,
            ),
        }
    }
}

pub(crate) struct PublicationResult {
    pub(crate) fact: ExecutorFact,
    pub(crate) cause: Option<(HostFailureRef, PublicationError)>,
}

impl PublicationResult {
    pub(super) fn new(
        effect: AttemptActionId,
        result: Result<PublicationApplied, PublicationError>,
    ) -> Self {
        let (result, cause) = match result {
            Ok(applied) => (Ok(applied), None),
            Err(error) => {
                let reference =
                    HostFailureRef(NonZeroU64::new(effect.get()).expect("nonzero action"));
                let projected = AttemptFailure::Host(HostProjectedFailure {
                    original: reference,
                    kind: HostFailureKind::Execution,
                    class: error.preparation_input().attempt_class(),
                    site: AttemptFailureSite::Attempt,
                });
                (Err(projected), Some((reference, error)))
            }
        };
        Self {
            fact: ExecutorFact::PublicationApplied { effect, result },
            cause,
        }
    }
}

pub(crate) struct Publications {
    activation: AttemptActivationIdentity,
    observation: Arc<OriginalAttemptObservation>,
    protocol: AttemptProtocolFactsPublisher,
    unobserved: Option<(StatementExecutionWriter, bool)>,
    profile: Option<TaskFinalInfoCollector>,
    reads: Arc<DiagnosticReads>,
    ready: Option<ComputationReadyToken>,
    #[cfg(novarocks_dev_controls)]
    root_observer: Option<crate::preparation_diagnostics::StatementObservationHandle>,
    #[cfg(novarocks_dev_controls)]
    split_observer: Option<Arc<crate::test_session::control_rpc::ControlRpc>>,
}

impl Publications {
    pub(crate) fn new(
        observation: Arc<OriginalAttemptObservation>,
        publications: ManifestPublications,
        profile: Option<TaskFinalInfoCollector>,
        diagnostics: Arc<DiagnosticReads>,
        #[cfg(novarocks_dev_controls)] root_observer: Option<
            crate::preparation_diagnostics::StatementObservationHandle,
        >,
        #[cfg(novarocks_dev_controls)] split_observer: Option<
            Arc<crate::test_session::control_rpc::ControlRpc>,
        >,
    ) -> Self {
        Self {
            activation: observation.activation(),
            observation,
            protocol: publications.protocol,
            unobserved: publications.unobserved_statement,
            profile,
            reads: diagnostics,
            ready: None,
            #[cfg(novarocks_dev_controls)]
            root_observer,
            #[cfg(novarocks_dev_controls)]
            split_observer,
        }
    }

    pub(crate) fn writer(&self) -> Option<&StatementExecutionWriter> {
        self.protocol.statement_execution()
    }

    pub(crate) fn observation(&self) -> &OriginalAttemptObservation {
        &self.observation
    }

    /// Only a started attempt can make unavailable statistics visible.
    pub(crate) fn note_unobserved_attempt(&mut self) {
        if let Some((writer, output)) = self.unobserved.take() {
            writer.note_unobserved_attempt(output);
        }
    }

    pub(crate) fn register_computation_cut(
        &mut self,
        ready: ComputationReadyToken,
    ) -> Result<(), PublicationError> {
        if ready.activation() != self.activation || self.ready.is_some_and(|held| held != ready) {
            return Err(PublicationError::ForeignOriginalComputationCut);
        }
        self.observation
            .commit_registered_cut(ready, &mut || Ok(()))
            .map_err(|_| PublicationError::ForeignOriginalComputationCut)?;
        self.ready = Some(ready);
        self.observation.notify_cut_registered();
        Ok(())
    }

    pub(crate) fn prepare_profile(
        &mut self,
        effect: AttemptActionId,
        cut: DiagnosticPublication,
    ) -> ProfileJob {
        ProfileJob {
            effect,
            observation: self.observation.clone(),
            ready: self.ready,
            profile: self.profile.take(),
            reads: self.reads.clone(),
            cut,
        }
    }

    pub(crate) fn publish(
        &mut self,
        effect: AttemptActionId,
        publication: &Publication,
    ) -> PublicationResult {
        PublicationResult::new(effect, self.apply(publication))
    }

    fn apply(&mut self, publication: &Publication) -> Result<PublicationApplied, PublicationError> {
        match publication {
            Publication::Counter(observation) => {
                if let Some(writer) = self.protocol.statement_execution() {
                    writer
                        .observe_counter(self.activation.execution(), observation)
                        .map_err(PublicationError::Statement)?;
                    #[cfg(novarocks_dev_controls)]
                    if let novarocks_coordination_types::CounterObservation::Stopped(counters) =
                        observation
                        && self.protocol.has_selected_failure()
                    {
                        let identity = counters.identity();
                        let execution = identity.query_execution_id();
                        eprintln!(
                            "{} execution_id={}:{}:{} stage={} task={} backend={} version={}",
                            novarocks_observation_markers::TASK_FINAL_COUNTERS_OBSERVED,
                            execution.query_id().high(),
                            execution.query_id().low(),
                            execution.attempt_id().get(),
                            identity.stage_id().get(),
                            identity.task_id().get(),
                            identity.worker_process_id(),
                            counters.version().get(),
                        );
                    }
                }
                Ok(PublicationApplied::Counter)
            }
            Publication::ProtocolBatch(batch) => {
                let published = self
                    .protocol
                    .publish_core_batch(self.activation, batch)
                    .map_err(|error| PublicationError::Protocol(Box::new(error)))?;
                // The delivery pump may finish before the last dequeue. Only
                // the original protocol publisher sees the accepted final cut.
                #[cfg(novarocks_dev_controls)]
                if published && let Some(observer) = &self.split_observer {
                    for status in batch.changes.iter().filter_map(|row| row.status.as_ref()) {
                        if status.is_terminal() {
                            observer.terminal_split_progress(status);
                        }
                    }
                }
                Ok(PublicationApplied::ProtocolBatch { published })
            }
            Publication::FinalTaskInfo(reference) => {
                let profile = self
                    .profile
                    .as_mut()
                    .ok_or(PublicationError::MissingProfileObserver)?;
                let info = self.reads.information(*reference, false)?;
                if info.key().identity() != reference.task() {
                    return Err(PublicationError::Protocol(Box::new(
                        TaskExecutionError::Schedule(
                            "core diagnostic payload names a foreign Task".into(),
                        ),
                    )));
                }
                if let Some(writer) = self.protocol.statement_execution() {
                    writer
                        .observe_final_task_info(Arc::clone(&info))
                        .map_err(PublicationError::Statement)?;
                }
                profile.collected.push(info);
                Ok(PublicationApplied::FinalTaskInfo)
            }
            Publication::TaskSummary(summary) => {
                use novarocks_attempt::effect::TaskSummaryPublication;
                let writer = self.protocol.statement_execution();
                let recorded = match *summary {
                    TaskSummaryPublication::Available {
                        reference,
                        retain_for_profile,
                    } => {
                        let info = self.reads.information(reference, retain_for_profile)?;
                        writer.map(|writer| writer.observe_final_task_info(info))
                    }
                    TaskSummaryPublication::Missing { task, reason } => {
                        use novarocks_attempt::publication::DiagnosticMissing;
                        use novarocks_execution_types::OperationOutcome;
                        use novarocks_query::query_control::StatementDetailMissingReason as Missing;
                        let projected = match reason {
                            DiagnosticMissing::Unavailable(OperationOutcome::Gone)
                            | DiagnosticMissing::ReadFailed => Missing::Lost,
                            DiagnosticMissing::Unavailable(OperationOutcome::ResourceExhausted) => {
                                Missing::StorageUnavailable
                            }
                            _ => Missing::Unavailable,
                        };
                        writer.map(|writer| writer.observe_missing_task_info(task, projected))
                    }
                };
                if let Some(Err(error)) = recorded {
                    return Err(PublicationError::Statement(error));
                }
                Ok(PublicationApplied::TaskSummary)
            }
            Publication::Diagnostics(_) => {
                unreachable!("profiles are assembled on the data runtime")
            }
            Publication::DevRootObservation {
                task,
                status_version,
                installed,
            } => {
                #[cfg(novarocks_dev_controls)]
                if let Some(observer) = &self.root_observer {
                    observer.publish_root_status(
                        crate::preparation_diagnostics::StatementRootStatusObservation {
                            root: *task,
                            installed: *installed,
                            status_version: *status_version,
                        },
                    );
                }
                #[cfg(not(novarocks_dev_controls))]
                let _ = (task, status_version, installed);
                Ok(PublicationApplied::DevRootObservation)
            }
        }
    }
}

#[cfg(test)]
mod tests;
