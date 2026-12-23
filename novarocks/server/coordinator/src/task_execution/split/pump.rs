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

//! One prepared assignment executor. The scheduler may report its first
//! failure before the Connector close returns or the runner exits.

use super::{Emit, SplitEvent, SplitFact, desk::SplitDesk};
use crate::{
    query_execution::{
        split_assignment::SplitAssignmentSchedulerError,
        split_assignment_round::{
            RoundSplitAssignmentPlan,
            executor::{
                OriginalSplitPublisher, SplitAssignmentExecutor, SplitAssignmentProfileRead,
            },
        },
    },
    rpc::data_runtime::CoordinatorDataRuntime,
    task_execution::{
        error::{TaskExecutionError, project_task_error},
        pump_health::PumpCloseUnresolved,
    },
};
use novarocks_attempt::{
    effect::EffectBody,
    failure::{AttemptFailure, HostFailureRef},
    input::ExecutorFact,
    publication::SplitDiagnosticObservation,
    start::PayloadRef,
};
use novarocks_cluster_types::UniqueId;
use novarocks_connector_api::connector::read_stack::SplitSourceProfile;
use novarocks_coordination_types::AttemptActionId;
use novarocks_execution_types::{QueryExecutionId, TaskIdentity};
use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    sync::{Arc, OnceLock},
};

pub(crate) struct SplitPump {
    pump: PayloadRef,
    executor: Arc<SplitAssignmentExecutor>,
    desk: Arc<SplitDesk>,
    profile: Arc<OnceLock<SplitSourceProfile>>,
}

impl SplitPump {
    pub(crate) fn prepare(
        pump: PayloadRef,
        execution: QueryExecutionId,
        plan: RoundSplitAssignmentPlan,
        tasks: BTreeMap<UniqueId, TaskIdentity>,
        data_runtime: CoordinatorDataRuntime,
        profile: Arc<OnceLock<SplitSourceProfile>>,
    ) -> Option<Arc<Self>> {
        let desk = SplitDesk::new(pump, execution, tasks);
        #[cfg(novarocks_dev_controls)]
        desk.observe_with(&data_runtime);
        let executor =
            SplitAssignmentExecutor::prepare(execution, plan, desk.clone(), data_runtime)?;
        Some(Arc::new(Self {
            pump,
            executor,
            desk,
            profile,
        }))
    }

    #[cfg(test)]
    pub(crate) const fn reference(&self) -> PayloadRef {
        self.pump
    }

    pub(crate) fn apply_notice(&self, notice: &EffectBody) -> Result<(), TaskExecutionError> {
        self.desk.apply_notice(notice)
    }

    pub(crate) fn request_stop(&self) {
        self.executor.request_stop();
        self.desk.stop_notices();
    }

    pub(crate) fn has_started(&self) -> bool {
        self.executor.has_started()
    }

    pub(crate) fn unresolved(&self) -> Option<PumpCloseUnresolved> {
        self.executor.unresolved()
    }

    /// The release job waits for this only after collecting all attempt jobs.
    /// A dormant pump has no protocol recipient. Check unresolved separately
    /// from the Connector's business result before releasing the originals.
    pub(crate) async fn close_unstarted(self: Arc<Self>) -> Result<(), TaskExecutionError> {
        let result = self
            .executor
            .clone()
            .close_unstarted()
            .await
            .ok_or_else(|| {
                TaskExecutionError::Schedule("split assignment has already started".into())
            })?;
        self.desk.close();
        result
    }

    pub(crate) async fn run(self: Arc<Self>, action: AttemptActionId, emit: Emit) {
        self.desk.start(self.executor.wake_handle(), emit.clone());
        let publisher = Publisher {
            pump: self.pump,
            profile: &self.profile,
            emit: &emit,
            reference: HostFailureRef(NonZeroU64::new(action.get()).expect("split start action")),
            first: OnceLock::new(),
        };
        let result = self.executor.clone().run_admitted(&publisher).await;
        self.desk.close();
        if let Some(unresolved) = self.unresolved() {
            emit(SplitEvent::Unresolved(unresolved));
        }
        let result = result.map(|_| ()).map_err(|cause| publisher.fail(cause));
        publisher.publish(
            ExecutorFact::PumpFinished {
                pump: self.pump,
                result,
            },
            None,
        );
    }
}

struct Publisher<'a> {
    pump: PayloadRef,
    profile: &'a OnceLock<SplitSourceProfile>,
    emit: &'a Emit,
    reference: HostFailureRef,
    first: OnceLock<AttemptFailure>,
}

impl Publisher<'_> {
    fn publish(&self, fact: ExecutorFact, cause: Option<TaskExecutionError>) {
        (self.emit)(SplitEvent::Fact(Box::new(SplitFact {
            fact,
            cause: cause.map(|cause| (self.reference, cause)),
        })));
    }

    /// A close error must not replace an earlier enumeration failure. Register
    /// the rich cause exactly once, in the same event as its first use.
    fn fail(&self, cause: TaskExecutionError) -> AttemptFailure {
        self.first
            .get_or_init(|| {
                let failure = project_task_error(self.reference, &cause);
                self.publish(
                    ExecutorFact::PumpFailed {
                        pump: self.pump,
                        failure: failure.clone(),
                    },
                    Some(cause),
                );
                failure
            })
            .clone()
    }
}

impl OriginalSplitPublisher for Publisher<'_> {
    fn publish_original_failure(
        &self,
        failure: SplitAssignmentSchedulerError,
    ) -> Result<(), TaskExecutionError> {
        self.fail(TaskExecutionError::SplitAssignment(failure));
        Ok(())
    }

    fn publish_original_profile(
        &self,
        observation: SplitAssignmentProfileRead,
    ) -> Result<(), TaskExecutionError> {
        let observation = match observation {
            SplitAssignmentProfileRead::Available(profile) => {
                assert!(self.profile.set(profile).is_ok(), "one split profile");
                SplitDiagnosticObservation::Available(self.pump)
            }
            SplitAssignmentProfileRead::Failed => SplitDiagnosticObservation::Failed,
            #[cfg(test)]
            SplitAssignmentProfileRead::Pending | SplitAssignmentProfileRead::SourceGone => {
                unreachable!("the executor publishes only settled profiles")
            }
        };
        self.publish(
            ExecutorFact::SplitProfile {
                pump: self.pump,
                observation,
            },
            None,
        );
        Ok(())
    }
}
