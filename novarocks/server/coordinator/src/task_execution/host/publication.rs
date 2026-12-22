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

//! Publication executes only core-selected facts through the original owners.
//! The common Source retains this move-only record and serializes its metadata
//! jobs; these methods run outside the actor poller and every runtime lock.

use super::pumps::{DiagnosticRecords, PumpRecordError};
use crate::query_execution::logical_binding::{
    OriginalAttemptObservation, OriginalComputationCutPublisher, OriginalProfilePublication,
};
use crate::task_execution::diagnostics::DiagnosticSourceSnapshot;
pub(crate) use crate::task_execution::diagnostics::{
    AttemptDiagnosticSources, OriginalDiagnosticRecords,
};
#[cfg(test)]
pub(crate) use crate::task_execution::diagnostics::{
    DiagnosticPayloadAddress, OriginalDiagnosticPayload,
};
use crate::task_execution::{
    error::TaskExecutionError, profile_diagnostics::TaskFinalInfoCollector,
    protocol_facts::AttemptProtocolFactsPublisher,
};
use novarocks_attempt::{
    effect::Publication,
    failure::{
        AttemptFailure, AttemptFailureSite, HostFailureKind, HostFailureRef, HostProjectedFailure,
    },
    input::{AttemptInput, ExecutorFact, PublicationApplied},
};
use novarocks_coordination_types::{AttemptActionId, AttemptActivationIdentity};
#[cfg(test)]
use novarocks_execution_types::TaskIdentity;
use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
use novarocks_query::{
    api::{ComputationReadyToken, QueryExecutionError},
    execution_error::{ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason},
};
use std::sync::{Arc, Mutex, OnceLock, Weak};

#[derive(Debug)]
pub(crate) enum PublicationError {
    MissingProfileObserver,
    MissingDiagnosticRecords,
    MissingOriginalComputationCut,
    MissingDiagnosticSources,
    ForeignOriginalComputationCut,
    ForeignRootFactHandoff,
    Protocol(Box<TaskExecutionError>),
    Diagnostic(PumpRecordError),
    Observation(QueryExecutionError),
}
impl std::fmt::Display for PublicationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Protocol(error) => write!(f, "original attempt publication failed: {error}"),
            Self::Diagnostic(error) => write!(f, "original diagnostic publication failed: {error}"),
            Self::Observation(error) => write!(f, "original observation receipt failed: {error}"),
            other => write!(f, "attempt publication custody invariant failed: {other:?}"),
        }
    }
}
impl std::error::Error for PublicationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Protocol(error) => Some(error.as_ref()),
            Self::Diagnostic(error) => Some(error),
            Self::Observation(error) => Some(error),
            _ => None,
        }
    }
}

/// The original host error stays owned until the terminal or disposal
/// custodian receives it. The Core only sees the compact typed projection.
pub(crate) enum OriginalHostFailure {
    #[cfg(test)]
    Subscription(super::subscriptions::OriginalSubscriptionFailure),
    #[cfg(test)]
    Task(TaskExecutionError),
    Publication(PublicationError),
}

pub(crate) type PublicationInput = (AttemptInput, Option<(HostFailureRef, OriginalHostFailure)>);

impl OriginalHostFailure {
    pub(crate) fn preparation_input(&self) -> ExecutionFailureInput {
        match self {
            #[cfg(test)]
            Self::Subscription(original) => original.preparation_input(),
            #[cfg(test)]
            Self::Task(original) => original.preparation_input(),
            Self::Publication(PublicationError::Protocol(original)) => original.preparation_input(),
            Self::Publication(_) => ExecutionFailureInput::new(
                QueryFailureReason::PreparationProtocol.failure_fact(),
                SafeDetail::truncating("Attempt publication failed"),
                ExecutionFailureSite::Coordinator,
            ),
        }
    }
}

/// Holds the canonical publisher and the original immutable diagnostic lookup.
/// The paid Publication Source admits one publication at a time.
pub(crate) struct AttemptPublicationOwner {
    activation: AttemptActivationIdentity,
    record: tokio::sync::Mutex<PublicationRecord>,
    diagnostics: Option<Arc<dyn OriginalDiagnosticRecords>>,
    port_root: OnceLock<Arc<super::port::root_control::RootControlRequests>>,
    observation: OnceLock<Weak<OriginalAttemptObservation>>,
    registered_cut: Mutex<Option<ComputationReadyToken>>,
}

impl OriginalComputationCutPublisher for AttemptPublicationOwner {
    fn register_ready_with(
        &self,
        original: ComputationReadyToken,
        commit: &mut dyn FnMut() -> Result<(), super::port::control::PortControlError>,
    ) -> Result<(), super::port::control::PortControlError> {
        use super::port::control::PortControlError;
        let mut registered = self
            .registered_cut
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if original.activation() != self.activation
            || registered.is_some_and(|previous| previous != original)
        {
            return Err(PortControlError::ConflictingCut);
        }
        if let Some(row) = self.observation.get() {
            let row = row.upgrade().ok_or(PortControlError::Closed)?;
            row.commit_registered_cut(original, commit)?;
        } else {
            commit()?;
        }
        *registered = Some(original);
        Ok(())
    }
}

impl AttemptPublicationOwner {
    pub(crate) fn new(
        record: PublicationRecord,
        diagnostics: Option<Arc<dyn OriginalDiagnosticRecords>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            activation: record.activation,
            record: tokio::sync::Mutex::new(record),
            diagnostics,
            port_root: OnceLock::new(),
            observation: OnceLock::new(),
            registered_cut: Mutex::new(None),
        })
    }

    pub(crate) fn activation(&self) -> AttemptActivationIdentity {
        self.activation
    }

    pub(crate) fn bind_port_root(
        &self,
        original: Arc<super::port::root_control::RootControlRequests>,
    ) {
        assert_eq!(original.binding().activation(), self.activation);
        assert!(
            self.port_root.set(original).is_ok(),
            "one original port root binding"
        );
    }

    pub(crate) fn bind_observation(self: &Arc<Self>, original: &Arc<OriginalAttemptObservation>) {
        assert_eq!(self.activation, original.activation());
        assert!(
            self.observation.set(Arc::downgrade(original)).is_ok(),
            "one original publication observation row"
        );
        original.bind_publisher(self);
    }

    pub(crate) fn matches_root(&self, binding: &super::observations::RootControlBinding) -> bool {
        self.port_root
            .get()
            .is_some_and(|root| root.binding().same_original(binding))
    }

    pub(crate) fn acknowledge_root_fact(
        &self,
        original: &Arc<crate::control_runtime::transport_withdrawal::AttemptEffectEnvelope>,
        receipt: super::port::facts::RootStatusFactReceipt,
    ) -> (AttemptInput, Option<(HostFailureRef, OriginalHostFailure)>) {
        Self::publication_result(
            original.protocol.id,
            receipt
                .confirm(self.activation, original)
                .map(|()| PublicationApplied::RootStatus)
                .map_err(|_| PublicationError::ForeignRootFactHandoff),
        )
    }

    pub(crate) fn acknowledge_root_reply(
        &self,
        original: &Arc<crate::control_runtime::transport_withdrawal::AttemptEffectEnvelope>,
        receipt: super::port::root_control::RootReplyFactReceipt,
    ) -> Result<Option<PublicationInput>, PublicationError> {
        let seal = receipt
            .confirm(self.activation, original)
            .map_err(|_| PublicationError::ForeignRootFactHandoff)?;
        Ok(seal.then(|| {
            Self::publication_result(original.protocol.id, Ok(PublicationApplied::SealResult))
        }))
    }

    pub(crate) async fn publish(
        &self,
        effect: AttemptActionId,
        publication: &Publication,
    ) -> (AttemptInput, Option<(HostFailureRef, OriginalHostFailure)>) {
        Self::publication_result(effect, self.apply(publication).await)
    }

    fn publication_result(
        effect: AttemptActionId,
        result: Result<PublicationApplied, PublicationError>,
    ) -> (AttemptInput, Option<(HostFailureRef, OriginalHostFailure)>) {
        let (result, failure) = match result {
            Ok(applied) => (Ok(applied), None),
            Err(error) => {
                let reference = HostFailureRef(std::num::NonZeroU64::new(effect.get()).unwrap());
                let original = OriginalHostFailure::Publication(error);
                let projected = AttemptFailure::Host(HostProjectedFailure {
                    original: reference,
                    kind: HostFailureKind::Execution,
                    class: original.preparation_input().attempt_class(),
                    site: AttemptFailureSite::Attempt,
                });
                (Err(projected), Some((reference, original)))
            }
        };
        (
            AttemptInput::Executor(ExecutorFact::PublicationApplied { effect, result }),
            failure,
        )
    }

    async fn apply(
        &self,
        publication: &Publication,
    ) -> Result<PublicationApplied, PublicationError> {
        let Publication::Diagnostics(cut) = publication else {
            return self.record.lock().await.publish(publication, None);
        };
        let records = self.diagnostics.as_deref();
        let sources = records
            .ok_or(PublicationError::MissingDiagnosticSources)
            .and_then(|records| {
                DiagnosticSourceSnapshot::resolve(cut, records)
                    .map_err(|error| PublicationError::Protocol(Box::new(error)))
            });
        let (result, profile, ready) = {
            let mut record = self.record.lock().await;
            let registered = *self
                .registered_cut
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let result = registered
                .ok_or(PublicationError::MissingOriginalComputationCut)
                .and_then(|ready| record.register_computation_cut(ready))
                .and(sources)
                .and_then(|sources| record.publish(publication, Some(sources)));
            (result, record.profile.take(), record.ready)
        };
        #[cfg(test)]
        if let Err(error) = &result {
            eprintln!("original profile publication refused: {error:?}");
        }
        let result = if let Some(original) = self.observation.get().and_then(Weak::upgrade) {
            match result {
                Ok(applied) => {
                    let receipt = ready.ok_or(PublicationError::MissingOriginalComputationCut)
                        .and_then(|ready| original.profile_published(OriginalProfilePublication::Published {
                            cut: ready,
                            selected_at: cut.sources.selected_at,
                            closure: match cut.closure {
                                novarocks_attempt::publication::DiagnosticClosure::FrontierSettled => crate::task_execution::profile_diagnostics::ProfileDiagnosticClosure::FrontierSettled,
                                novarocks_attempt::publication::DiagnosticClosure::ObservationDeadline => crate::task_execution::profile_diagnostics::ProfileDiagnosticClosure::ObservationDeadline,
                                novarocks_attempt::publication::DiagnosticClosure::Cancelled => crate::task_execution::profile_diagnostics::ProfileDiagnosticClosure::Cancelled,
                            },
                        }).map_err(PublicationError::Observation));
                    if receipt.is_err() {
                        original.profile_failed(QueryExecutionError::from_execution(
                            ExecutionFailureInput::new(
                                QueryFailureReason::PreparationProtocol.failure_fact(),
                                SafeDetail::truncating(
                                    "the original profile publication receipt was refused",
                                ),
                                ExecutionFailureSite::Coordinator,
                            ),
                        ));
                    }
                    receipt.map(|()| applied)
                }
                Err(error) => {
                    original.profile_failed(QueryExecutionError::from_execution(
                        ExecutionFailureInput::new(
                            QueryFailureReason::PreparationProtocol.failure_fact(),
                            SafeDetail::truncating("the original profile publication failed"),
                            ExecutionFailureSite::Coordinator,
                        ),
                    ));
                    Err(error)
                }
            }
        } else if self.observation.get().is_some() {
            result.and_then(|_| {
                Err(PublicationError::Observation(
                    QueryExecutionError::from_execution(ExecutionFailureInput::new(
                        QueryFailureReason::PreparationProtocol.failure_fact(),
                        SafeDetail::truncating(
                            "the original profile publication observation row is unavailable",
                        ),
                        ExecutionFailureSite::Coordinator,
                    )),
                ))
            })
        } else {
            result
        };
        // The one-shot cut is now settled. The receiver retains a published
        // snapshot, and a failed cut closes its watch. Leaving the sender in
        // the record would keep reply aliases through host exit, which itself
        // waits for the original send retirement.
        drop(profile);
        if let Some(records) = records {
            records.publication_complete();
        }
        result
    }
}

pub(crate) struct PublicationRecord {
    activation: AttemptActivationIdentity,
    protocol: AttemptProtocolFactsPublisher,
    profile: Option<TaskFinalInfoCollector>,
    diagnostic_records: Option<Arc<DiagnosticRecords>>,
    ready: Option<ComputationReadyToken>,
    #[cfg(novarocks_dev_controls)]
    root_observer: Option<crate::preparation_diagnostics::StatementObservationHandle>,
    #[cfg(novarocks_dev_controls)]
    pub(super) split_observer: Option<Arc<crate::test_session::control_rpc::ControlRpc>>,
}
impl PublicationRecord {
    pub(in crate::task_execution) fn new(
        activation: AttemptActivationIdentity,
        protocol: AttemptProtocolFactsPublisher,
        profile: Option<TaskFinalInfoCollector>,
        diagnostic_records: Option<Arc<DiagnosticRecords>>,
    ) -> Self {
        Self {
            activation,
            protocol,
            profile,
            diagnostic_records,
            ready: None,
            #[cfg(novarocks_dev_controls)]
            root_observer: None,
            #[cfg(novarocks_dev_controls)]
            split_observer: None,
        }
    }
    /// The bridge transfers the original token before submitting convergence.
    /// A value projection cannot replace or remint this original token.
    pub(crate) fn register_computation_cut(
        &mut self,
        ready: ComputationReadyToken,
    ) -> Result<(), PublicationError> {
        if ready.activation() != self.activation || self.ready.is_some_and(|held| held != ready) {
            return Err(PublicationError::ForeignOriginalComputationCut);
        }
        self.ready = Some(ready);
        Ok(())
    }
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn register_root_observer(
        &mut self,
        observer: crate::preparation_diagnostics::StatementObservationHandle,
    ) {
        assert!(
            self.root_observer.is_none(),
            "the original root observer is installed once"
        );
        self.root_observer = Some(observer);
    }
    pub(crate) fn publish(
        &mut self,
        publication: &Publication,
        mut sources: Option<DiagnosticSourceSnapshot>,
    ) -> Result<PublicationApplied, PublicationError> {
        match publication {
            Publication::Counter(observation) => {
                if let Some(writer) = self.protocol.statement_execution() {
                    writer
                        .observe_counter(self.activation.execution(), observation)
                        .map_err(|error| {
                            PublicationError::Protocol(Box::new(TaskExecutionError::Schedule(
                                error.to_string(),
                            )))
                        })?;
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
                let info = self
                    .diagnostic_records
                    .as_ref()
                    .ok_or(PublicationError::MissingDiagnosticRecords)?
                    .take_information(*reference)
                    .map_err(PublicationError::Diagnostic)?;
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
                        .map_err(|error| {
                            PublicationError::Protocol(Box::new(TaskExecutionError::Schedule(
                                error.to_string(),
                            )))
                        })?;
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
                        let records = self
                            .diagnostic_records
                            .as_ref()
                            .ok_or(PublicationError::MissingDiagnosticRecords)?;
                        let info = if retain_for_profile {
                            records.share_information(reference)
                        } else {
                            records.take_information(reference)
                        }
                        .map_err(PublicationError::Diagnostic)?;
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
                    return Err(PublicationError::Protocol(Box::new(
                        TaskExecutionError::Schedule(error.to_string()),
                    )));
                }
                Ok(PublicationApplied::TaskSummary)
            }
            Publication::Diagnostics(cut) => {
                let ready = self
                    .ready
                    .ok_or(PublicationError::MissingOriginalComputationCut)?;
                let sources = sources
                    .take()
                    .ok_or(PublicationError::MissingDiagnosticSources)?;
                let profile = self
                    .profile
                    .as_mut()
                    .ok_or(PublicationError::MissingProfileObserver)?;
                profile
                    .publish_core_cut(ready, cut, sources, |reference| {
                        self.diagnostic_records
                            .as_ref()
                            .ok_or_else(|| {
                                TaskExecutionError::Schedule(
                                    "diagnostic selection has no original canonical records".into(),
                                )
                            })?
                            .take_information(reference)
                            .map_err(|error| TaskExecutionError::Schedule(error.to_string()))
                    })
                    .map_err(|error| PublicationError::Protocol(Box::new(error)))?;
                Ok(PublicationApplied::Diagnostics)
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
pub(super) mod tests;
