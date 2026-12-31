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

use super::binding::OriginalAttemptObservation;
use crate::preparation::manifest_projection::{ManifestPublications, UnobservedAttempt};
use crate::{
    execution_error::{ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason},
    query_control::{StatementExecutionError, StatementExecutionWriter},
};
use novarocks_attempt::{
    effect::Publication,
    failure::{
        AttemptFailure, AttemptFailureSite, HostFailureKind, HostFailureRef, HostProjectedFailure,
    },
    input::{ExecutorFact, PublicationApplied},
};
use novarocks_coordination::delivery::ComputationReadyToken;
use novarocks_coordination_types::{AttemptActionId, AttemptActivationIdentity};
use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
use std::{num::NonZeroU64, sync::Arc};

#[derive(Debug)]
pub enum PublicationError {
    ForeignOriginalComputationCut,
    Protocol(Box<TaskExecutionError>),
    Statement(StatementExecutionError),
}

impl std::fmt::Display for PublicationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Protocol(error) => write!(f, "original attempt publication failed: {error}"),
            Self::Statement(error) => write!(f, "original statement publication failed: {error}"),
            other => write!(f, "attempt publication invariant failed: {other:?}"),
        }
    }
}

impl std::error::Error for PublicationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Protocol(error) => Some(error.as_ref()),
            Self::Statement(error) => Some(error),
            _ => None,
        }
    }
}

impl PublicationError {
    pub fn preparation_input(&self) -> ExecutionFailureInput {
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

pub struct PublicationResult {
    pub fact: ExecutorFact,
    pub cause: Option<(HostFailureRef, PublicationError)>,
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

pub struct Publications {
    #[cfg(novarocks_dev_controls)]
    usage_observation: Option<crate::preparation_diagnostics::UsageObservation>,
    activation: AttemptActivationIdentity,
    observation: Arc<OriginalAttemptObservation>,
    protocol: AttemptProtocolFactsPublisher,
    unobserved: Option<UnobservedAttempt>,
    #[cfg(novarocks_dev_controls)]
    root_observer: Option<crate::preparation_diagnostics::StatementObservationHandle>,
    #[cfg(novarocks_dev_controls)]
    split_observer: Option<Arc<dyn novarocks_coordination::runtime::ports::ControlObserver>>,
}

impl Publications {
    pub fn new(
        observation: Arc<OriginalAttemptObservation>,
        publications: ManifestPublications,
        #[cfg(novarocks_dev_controls)] root_observer: Option<
            crate::preparation_diagnostics::StatementObservationHandle,
        >,
        #[cfg(novarocks_dev_controls)] split_observer: Option<
            Arc<dyn novarocks_coordination::runtime::ports::ControlObserver>,
        >,
    ) -> Self {
        Self {
            activation: observation.activation,
            observation,
            protocol: publications.protocol,
            #[cfg(novarocks_dev_controls)]
            usage_observation: publications.usage_observation,
            unobserved: publications.unobserved_statement,
            #[cfg(novarocks_dev_controls)]
            root_observer,
            #[cfg(novarocks_dev_controls)]
            split_observer,
        }
    }

    pub fn writer(&self) -> Option<&StatementExecutionWriter> {
        self.protocol.statement_execution()
    }

    /// Only a started attempt adds work to its statement or can make
    /// unavailable statistics visible.
    pub fn attempt_started(&mut self) {
        self.protocol.start_statement_usage();
        if let Some(attempt) = self.unobserved.take() {
            attempt
                .writer
                .note_unobserved_attempt(attempt.execution, attempt.stages);
        }
    }

    pub fn register_computation_cut(
        &self,
        ready: ComputationReadyToken,
    ) -> Result<(), PublicationError> {
        self.observation
            .commit_registered_cut(ready)
            .map_err(|_| PublicationError::ForeignOriginalComputationCut)?;
        self.observation.notify_cut_registered();
        Ok(())
    }

    pub fn publish(
        &mut self,
        effect: AttemptActionId,
        publication: &Publication,
    ) -> PublicationResult {
        PublicationResult::new(effect, self.apply(publication))
    }

    fn apply(&mut self, publication: &Publication) -> Result<PublicationApplied, PublicationError> {
        match publication {
            Publication::Counter(observation) => {
                self.protocol
                    .observe_counter(observation)
                    .map_err(|error| PublicationError::Protocol(Box::new(error)))?;
                #[cfg(novarocks_dev_controls)]
                if let novarocks_coordination_types::CounterObservation::Stopped(receipt) =
                    observation
                    && let Some(observer) = &self.usage_observation
                {
                    observer.accepted(
                        receipt.identity(),
                        "stop",
                        receipt.version().get(),
                        receipt.final_counters(),
                        None,
                        0,
                    );
                }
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
                #[cfg(novarocks_dev_controls)]
                if published && let Some(observer) = &self.usage_observation {
                    for status in batch.changes.iter().filter_map(|row| row.status.as_ref()) {
                        if let Some(counters) = status.execution_counters() {
                            observer.accepted(
                                status.identity(),
                                if status.is_terminal() {
                                    "terminal"
                                } else {
                                    "running"
                                },
                                status.version().get(),
                                counters,
                                status.resources().memory_reservation_bytes(),
                                batch.owner_revision,
                            );
                        }
                    }
                }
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
            Publication::Node(_) => unreachable!("node facts go to the collector"),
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

#[cfg(any(test, feature = "test-support"))]
impl Publications {
    pub fn activation(&self) -> AttemptActivationIdentity {
        self.activation
    }
    pub fn protocol_mut(&mut self) -> &mut AttemptProtocolFactsPublisher {
        &mut self.protocol
    }
    pub fn unobserved_mut(&mut self) -> &mut Option<UnobservedAttempt> {
        &mut self.unobserved
    }
    pub fn apply_for_test(
        &mut self,
        publication: &Publication,
    ) -> Result<PublicationApplied, PublicationError> {
        self.apply(publication)
    }
}

use novarocks_coordination::error::TaskExecutionError;
type AttemptProtocolFactsPublisher =
    novarocks_coordination::protocol_facts::AttemptProtocolFactsPublisher<
        crate::query_control::StatementExecutionWriter,
    >;

impl novarocks_coordination::runtime::ports::Publish<StatementExecutionWriter> for Publications {
    fn writer(&self) -> Option<&StatementExecutionWriter> {
        self.writer()
    }
    fn attempt_started(&mut self) {
        self.attempt_started()
    }
    fn register_computation_cut(
        &self,
        ready: ComputationReadyToken,
    ) -> Result<(), ExecutionFailureInput> {
        self.register_computation_cut(ready)
            .map_err(|e| e.preparation_input())
    }
    fn publish(
        &mut self,
        id: AttemptActionId,
        publication: &Publication,
    ) -> novarocks_coordination::runtime::ports::PublicationResult {
        let result = self.publish(id, publication);
        novarocks_coordination::runtime::ports::PublicationResult {
            fact: result.fact,
            cause: result
                .cause
                .map(|(key, error)| (key, error.preparation_input())),
        }
    }
}
