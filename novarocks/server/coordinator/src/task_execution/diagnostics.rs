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

//! Final information reads and profile assembly.

#[cfg(test)]
mod collector;
mod sources;

#[cfg(all(test, novarocks_dev_controls))]
pub(crate) use sources::OriginalDiagnosticBinding;
use sources::SplitProfileLookup;
pub(crate) use sources::{
    AttemptDiagnosticSources, DiagnosticSourceSnapshot, OriginalDiagnosticRecords,
};
#[cfg(test)]
pub(crate) use sources::{DiagnosticPayloadAddress, OriginalDiagnosticPayload};

use super::{
    error::TaskExecutionError,
    profile_diagnostics::{ProfileDiagnosticClosure, TaskFinalInfoCollector},
    publish::{PublicationError, PublicationResult},
};
use crate::{
    query_execution::logical_binding::{OriginalAttemptObservation, OriginalProfilePublication},
    rpc::task_result_transport::{
        FinalNodeExecutionInfoRead, FinalReadError, FinalTaskInfoRead, TaskResultTransport,
    },
};
use novarocks_attempt::{
    failure::HostFailureRef,
    input::{
        DiagnosticRead, DiagnosticReadFailure, ExecutorFact, FinalTaskInfoProjection,
        FinalTaskInfoRef, PublicationApplied,
    },
    publication::{DiagnosticClosure, DiagnosticPublication},
    start::{AttemptStart, PayloadRef},
};
use novarocks_coordination_types::{
    AttemptActionId, AttemptRequestToken, MonotonicClock, MonotonicInstant,
};
use novarocks_execution_types::{
    FinalTaskInfo, FinalTaskInfoKey, NodeExecutionRef, SafeDetail, TaskIdentity, TaskStopVersion,
    failure::FailureProjection,
};
use novarocks_query::{
    api::{ComputationReadyToken, QueryExecutionError},
    execution_error::{ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason},
};
use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    sync::{Arc, Mutex},
};

/// How long one Task read may take if no observation window ends earlier.
const TASK_READ_LIMIT: std::time::Duration = std::time::Duration::from_secs(15);

struct TaskInformation {
    requested: TaskIdentity,
    info: Arc<FinalTaskInfo>,
}

/// Payloads outlive their reads. A late result is disposed by its own reference,
/// even when a deadline already froze a profile without it.
pub(crate) struct DiagnosticReads {
    transport: Arc<dyn TaskResultTransport>,
    clock: Arc<dyn MonotonicClock>,
    sources: Arc<AttemptDiagnosticSources>,
    nodes: BTreeMap<NodeExecutionRef, PayloadRef>,
    information: Mutex<BTreeMap<AttemptRequestToken, TaskInformation>>,
    failures: Mutex<BTreeMap<HostFailureRef, String>>,
}

impl DiagnosticReads {
    pub(crate) fn new(
        start: &AttemptStart,
        split: Option<SplitProfileLookup>,
        transport: Arc<dyn TaskResultTransport>,
        clock: Arc<dyn MonotonicClock>,
        next_payload: &mut NonZeroU64,
    ) -> Arc<Self> {
        let sources = AttemptDiagnosticSources::new(start, split);
        let observe_nodes =
            start.activation.policy.retain_diagnostics || start.observe_lifecycle_diagnostics;
        let nodes = start
            .plan
            .headers
            .iter()
            .filter(|(_, header)| observe_nodes && header.has_runtime_filter)
            .map(|(&node, _)| {
                let reference = PayloadRef(*next_payload);
                *next_payload = next_payload
                    .checked_add(1)
                    .expect("diagnostic payload namespace");
                (node, reference)
            })
            .collect();
        Arc::new(Self {
            transport,
            clock,
            sources,
            nodes,
            information: Default::default(),
            failures: Default::default(),
        })
    }

    fn deadline(&self, end: MonotonicInstant) -> tokio::time::Instant {
        let remaining = end.saturating_duration_since(self.clock.now());
        tokio::time::Instant::now() + remaining
    }

    fn failure(&self, effect: AttemptActionId, error: String) -> HostFailureRef {
        let reference = HostFailureRef(NonZeroU64::new(effect.get()).expect("nonzero action"));
        self.failures
            .lock()
            .expect("diagnostic failures")
            .insert(reference, error);
        reference
    }

    pub(crate) async fn read_node(
        &self,
        effect: AttemptActionId,
        request: AttemptRequestToken,
        node_execution: NodeExecutionRef,
        deadline: MonotonicInstant,
    ) -> ExecutorFact {
        let reference = self.nodes[&node_execution];
        let report = self
            .sources
            .node_execution_report(node_execution, reference)
            .expect("registered diagnostic node");
        let deadline = self.deadline(deadline);
        let timeout = || {
            Err(FinalReadError::Unanswered(
                "node execution diagnostic deadline reached".into(),
            ))
        };
        let result = if deadline <= tokio::time::Instant::now() {
            timeout()
        } else {
            tokio::time::timeout_at(
                deadline,
                self.transport
                    .final_node_execution_info(node_execution, deadline),
            )
            .await
            .unwrap_or_else(|_| timeout())
        };
        let result = match result {
            Ok(FinalNodeExecutionInfoRead::Available(info)) => {
                assert!(report.record(&info), "one final report per node");
                Ok(reference)
            }
            Ok(FinalNodeExecutionInfoRead::Unavailable(outcome)) => {
                Err(DiagnosticReadFailure::Unavailable(outcome))
            }
            Err(error) => Err(DiagnosticReadFailure::Failed(
                self.failure(effect, error.to_string()),
            )),
        };
        ExecutorFact::NodeExecutionInfoFinished {
            request,
            node_execution,
            result,
        }
    }

    pub(crate) async fn read_task(
        &self,
        effect: AttemptActionId,
        request: AttemptRequestToken,
        task: TaskIdentity,
        stop_version: TaskStopVersion,
        deadline: Option<MonotonicInstant>,
    ) -> ExecutorFact {
        let key = FinalTaskInfoKey::new(task, stop_version);
        let timeout = || {
            Err(FinalReadError::Unanswered(
                "task diagnostic deadline reached".into(),
            ))
        };
        let now = tokio::time::Instant::now();
        let limit = now + TASK_READ_LIMIT;
        let end = deadline.map_or(limit, |end| self.deadline(end).min(limit));
        let result = if end <= now {
            timeout()
        } else {
            tokio::time::timeout_at(end, async {
                match self.transport.final_task_info(key, end).await {
                    Err(FinalReadError::Unanswered(_)) => {
                        self.transport.final_task_info(key, end).await
                    }
                    settled => settled,
                }
            })
            .await
            .unwrap_or_else(|_| timeout())
        };
        let result = match result {
            Ok(FinalTaskInfoRead::Available(info)) => {
                // Keep the requested identity for disposal. Core separately
                // checks the returned key against the stopped Task.
                let key = info.key();
                self.information
                    .lock()
                    .expect("final Task information")
                    .insert(
                        request,
                        TaskInformation {
                            requested: task,
                            info,
                        },
                    );
                DiagnosticRead::Available(FinalTaskInfoProjection {
                    reference: FinalTaskInfoRef::new(request, task),
                    key,
                })
            }
            Ok(FinalTaskInfoRead::Unavailable(outcome)) => {
                tracing::debug!(%task, ?outcome, "Final task info is unavailable");
                DiagnosticRead::Unavailable(outcome)
            }
            Err(error) => {
                tracing::warn!(%task, %error, "Final task info could not be read");
                DiagnosticRead::Failed(self.failure(effect, error.to_string()))
            }
        };
        ExecutorFact::DiagnosticsFinished {
            request,
            task,
            result,
        }
    }

    pub(crate) fn discard_information(
        &self,
        reference: FinalTaskInfoRef,
    ) -> Option<Arc<FinalTaskInfo>> {
        let mut records = self.information.lock().expect("final Task information");
        let row = records.get(&reference.request())?;
        if row.requested != reference.task() {
            return None;
        }
        records.remove(&reference.request()).map(|row| row.info)
    }

    pub(super) fn information(
        &self,
        reference: FinalTaskInfoRef,
        retain: bool,
    ) -> Result<Arc<FinalTaskInfo>, PublicationError> {
        let info = if retain {
            self.information
                .lock()
                .expect("final Task information")
                .get(&reference.request())
                .filter(|row| row.requested == reference.task())
                .map(|row| Arc::clone(&row.info))
        } else {
            self.discard_information(reference)
        };
        info.ok_or(PublicationError::MissingInformation(reference))
    }

    /// The writer calls this after the last job exits, including late reads.
    pub(crate) fn detach_lifecycle(&self, original: &OriginalAttemptObservation) {
        if original.observes_lifecycle() {
            let selection = original.lifecycle_selection();
            if let Some(rollup) = self.sources.take_lifecycle_rollup(selection.as_deref()) {
                original.store_lifecycle(rollup);
            }
        }
    }
}

/// All row expansion and release of retained telemetry occur on the data runtime.
pub(crate) struct ProfileJob {
    pub(super) effect: AttemptActionId,
    pub(super) observation: Arc<OriginalAttemptObservation>,
    pub(super) ready: Option<ComputationReadyToken>,
    pub(super) profile: Option<TaskFinalInfoCollector>,
    pub(super) reads: Arc<DiagnosticReads>,
    pub(super) cut: DiagnosticPublication,
}

impl ProfileJob {
    pub(crate) fn run(mut self) -> PublicationResult {
        let result = self.assemble();
        if result.is_err() {
            Self::report_failure(&self.observation);
        }
        self.reads.sources.publication_complete();
        PublicationResult::new(self.effect, result)
    }

    /// Also used when a join reports no result for the profile job.
    pub(crate) fn report_failure(observation: &OriginalAttemptObservation) {
        observation.profile_failed(QueryExecutionError::from_execution(
            ExecutionFailureInput::new(
                QueryFailureReason::PreparationProtocol.failure_fact(),
                SafeDetail::truncating("the original profile publication failed"),
                ExecutionFailureSite::Coordinator,
            ),
        ));
    }

    fn assemble(&mut self) -> Result<PublicationApplied, PublicationError> {
        let ready = self
            .ready
            .ok_or(PublicationError::MissingOriginalComputationCut)?;
        let profile = self
            .profile
            .as_mut()
            .ok_or(PublicationError::MissingProfileObserver)?;
        let sources = DiagnosticSourceSnapshot::resolve(&self.cut, self.reads.sources.as_ref())
            .map_err(|error| PublicationError::Protocol(Box::new(error)))?;
        profile
            .publish_core_cut(ready, &self.cut, sources, |reference| {
                self.reads
                    .information(reference, false)
                    .map_err(|error| TaskExecutionError::Schedule(error.to_string()))
            })
            .map_err(|error| PublicationError::Protocol(Box::new(error)))?;
        let closure = match self.cut.closure {
            DiagnosticClosure::FrontierSettled => ProfileDiagnosticClosure::FrontierSettled,
            DiagnosticClosure::ObservationDeadline => ProfileDiagnosticClosure::ObservationDeadline,
            DiagnosticClosure::Cancelled => ProfileDiagnosticClosure::Cancelled,
        };
        self.observation
            .profile_published(OriginalProfilePublication::Published {
                cut: ready,
                selected_at: self.cut.sources.selected_at,
                closure,
            })
            .map_err(PublicationError::Observation)?;
        Ok(PublicationApplied::Diagnostics)
    }
}

#[cfg(test)]
pub(super) mod tests;
