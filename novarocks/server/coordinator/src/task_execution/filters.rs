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

//! Dynamic filter reads and feedback.

use crate::{
    rpc::task_result_transport::{
        DynamicFilterRead as HostRead, DynamicFilterReadError, RpcTaskResultTransport,
    },
    runtime_filter::{
        feedback::{RuntimeFilterFeedbackAdmission, RuntimeFilterFeedbackState},
        scan_inquiry::{ScanAnswer, ScanInquiry},
    },
    task_execution::error::{TaskExecutionError, project_task_error},
};
use novarocks_attempt::{
    failure::HostFailureRef,
    input::{DynamicFilterRead, ExecutorFact},
    start::PayloadRef,
};
use novarocks_coordination_types::{AttemptActionId, AttemptRequestToken};
use novarocks_execution_types::{DomainVersion, TaskIdentity, TaskOperationId};
use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

/// The writer registers the cause before submitting the corresponding fact.
pub(crate) struct FilterResult {
    pub(crate) fact: ExecutorFact,
    pub(crate) cause: Option<(HostFailureRef, TaskExecutionError)>,
    /// What the admission changed for scans that still asked.
    pub(crate) answers: Vec<ScanAnswer>,
}

struct Ready {
    task: TaskIdentity,
    payload: PayloadRef,
    read: HostRead,
}

/// Each Task may have a read in progress. Only its matching admission
/// consumes its payload. The core owns advertisement checks and the cursor.
pub(crate) struct DynamicFilters {
    pump: PayloadRef,
    transport: Arc<RpcTaskResultTransport>,
    feedback: Arc<RuntimeFilterFeedbackState>,
    #[cfg(novarocks_dev_controls)]
    observation: Option<crate::preparation_diagnostics::StatementObservationHandle>,
    #[cfg(novarocks_dev_controls)]
    read_started: AtomicBool,
    closed: AtomicBool,
    ready: Mutex<BTreeMap<AttemptRequestToken, Ready>>,
}

impl DynamicFilters {
    pub(crate) fn new(
        pump: PayloadRef,
        transport: Arc<RpcTaskResultTransport>,
        feedback: Arc<RuntimeFilterFeedbackState>,
        #[cfg(novarocks_dev_controls)] observation: Option<
            crate::preparation_diagnostics::StatementObservationHandle,
        >,
    ) -> Arc<Self> {
        #[cfg(novarocks_dev_controls)]
        if observation.is_some() {
            feedback.observe_publishers();
        }
        Arc::new(Self {
            #[cfg(novarocks_dev_controls)]
            read_started: AtomicBool::new(false),
            pump,
            transport,
            feedback,
            #[cfg(novarocks_dev_controls)]
            observation,
            closed: AtomicBool::new(false),
            ready: Mutex::default(),
        })
    }

    pub(crate) const fn reference(&self) -> PayloadRef {
        self.pump
    }

    /// Stop split assignment before closing the feedback required by its
    /// deferred sources. A previously issued read still owes its own result.
    pub(crate) fn close(&self) {
        if !self.closed.swap(true, Ordering::AcqRel) {
            // StopPump is issued after all emitted admissions have returned.
            self.ready.lock().expect("dynamic filter payload").clear();
            self.feedback.close();
        }
    }

    pub(crate) async fn read(
        &self,
        action: AttemptActionId,
        request: AttemptRequestToken,
        task: TaskIdentity,
        operation: TaskOperationId,
        acknowledged: Option<DomainVersion>,
        payload: PayloadRef,
    ) -> FilterResult {
        // Hold only the selected read job. Other Task reads and the writer keep running.
        #[cfg(novarocks_dev_controls)]
        if let Some(observer) = &self.observation
            && !self.read_started.swap(true, Ordering::AcqRel)
            && let Some(hold) = observer.selected_work_hold()
            && let Err(error) = hold.wait(novarocks_dev_controls::HOLD_FEEDBACK_READ).await
        {
            return self.read_result(
                action,
                request,
                task,
                payload,
                Err(DynamicFilterReadError::Refused(error)),
            );
        }
        let result = if self.closed.load(Ordering::Acquire) {
            Err(DynamicFilterReadError::Unavailable(
                "dynamic filter feedback stopped before the original read started".into(),
            ))
        } else {
            self.transport
                .dynamic_filters_async(operation, task, acknowledged)
                .await
        };
        self.read_result(action, request, task, payload, result)
    }

    fn read_result(
        &self,
        action: AttemptActionId,
        request: AttemptRequestToken,
        task: TaskIdentity,
        payload: PayloadRef,
        result: Result<HostRead, DynamicFilterReadError>,
    ) -> FilterResult {
        let failure = HostFailureRef(NonZeroU64::new(action.get()).expect("filter read action"));
        let mut cause = None;
        let result = match result {
            Ok(read) => match read.version() {
                Some(version) if !read.feedback().is_empty() => {
                    let mut ready = self.ready.lock().expect("dynamic filter payload");
                    if !self.closed.load(Ordering::Acquire) {
                        ready.insert(
                            request,
                            Ready {
                                task,
                                payload,
                                read,
                            },
                        );
                    }
                    DynamicFilterRead::Available {
                        version,
                        feedback: payload,
                    }
                }
                _ => DynamicFilterRead::Empty,
            },
            Err(DynamicFilterReadError::Unavailable(_)) => DynamicFilterRead::Unavailable(failure),
            Err(DynamicFilterReadError::Refused(detail)) => {
                let error = TaskExecutionError::Schedule(format!(
                    "dynamic filter read for task {task} was refused: {detail}"
                ));
                let refused = project_task_error(failure, &error);
                cause = Some((failure, error));
                DynamicFilterRead::Refused(refused)
            }
        };
        FilterResult {
            fact: ExecutorFact::DynamicFiltersRead {
                request,
                task,
                result,
            },
            cause,
            answers: Vec::new(),
        }
    }

    /// Blocking job. The feedback owner decodes domains and applies them in
    /// order. Earlier accepted channels survive a later rejection.
    pub(crate) fn admit(
        &self,
        action: AttemptActionId,
        request: AttemptRequestToken,
        task: TaskIdentity,
        version: DomainVersion,
        payload: PayloadRef,
        inquiries: &[ScanInquiry],
    ) -> FilterResult {
        let ready = {
            let mut held = self.ready.lock().expect("dynamic filter payload");
            match held.entry(request) {
                std::collections::btree_map::Entry::Occupied(entry)
                    if entry.get().task == task
                        && entry.get().payload == payload
                        && entry.get().read.version() == Some(version) =>
                {
                    Some(entry.remove())
                }
                _ => None,
            }
        };
        let admitted = match ready {
            Some(ready) => self.admit_read(task, ready.read),
            None => Err(TaskExecutionError::Schedule(format!(
                "no matching dynamic filter payload for task {task} at version {}",
                version.get()
            ))),
        };
        let failure =
            HostFailureRef(NonZeroU64::new(action.get()).expect("filter admission action"));
        let result = admitted
            .as_ref()
            .map(|_| ())
            .map_err(|error| project_task_error(failure, error));
        FilterResult {
            fact: ExecutorFact::DynamicFilterFeedbackAdmitted {
                request,
                task,
                result,
            },
            answers: match admitted {
                Ok(()) => inquiries
                    .iter()
                    .map(|inquiry| inquiry.answer(&self.feedback))
                    .collect(),
                Err(_) => Vec::new(),
            },
            cause: admitted.err().map(|error| (failure, error)),
        }
    }

    fn admit_read(&self, task: TaskIdentity, read: HostRead) -> Result<(), TaskExecutionError> {
        for value in read.feedback() {
            let admitted = self.feedback.admit_task_feedback_from(value, task);
            #[cfg(novarocks_dev_controls)]
            if let (Err(error), Some(observer)) = (&admitted, &self.observation) {
                use crate::runtime_filter::feedback::FeedbackAdmissionError;
                use novarocks_dev_controls::target_binding::FeedbackRejection;
                match error {
                    FeedbackAdmissionError::ForeignAttempt => {
                        observer.observe_feedback_rejection(task, FeedbackRejection::ForeignAttempt)
                    }
                    FeedbackAdmissionError::ContractDigest => {
                        observer.observe_feedback_rejection(task, FeedbackRejection::ContractDigest)
                    }
                    FeedbackAdmissionError::Other(_) => {}
                }
            }
            let detail = match admitted {
                Ok(RuntimeFilterFeedbackAdmission::Applied) => continue,
                Ok(disposition) => format!(
                    "dynamic filter feedback from task {task} channel {} was fenced as {disposition:?}",
                    value.channel_id()
                ),
                Err(detail) => format!(
                    "dynamic filter feedback from task {task} channel {} is not admissible: {detail}",
                    value.channel_id()
                ),
            };
            return Err(TaskExecutionError::Schedule(detail));
        }
        #[cfg(novarocks_dev_controls)]
        if self.observation.is_some() {
            let execution = task.query_execution_id();
            let query = execution.query_id();
            for value in read.feedback() {
                tracing::info!(
                    execution_id = %format_args!("{}:{}:{}", query.high(), query.low(), execution.attempt_id().get()),
                    worker = %task.worker_process_id(),stage=task.stage_id().get(),task=task.task_id().get(),
                    channel=value.channel_id(), version=read.version().expect("nonempty feedback").get(),
                    predicate=%self.feedback.observed_predicate(value.channel_id()),
                    "{}",novarocks_observation_markers::RF_FEEDBACK_ADMITTED,
                );
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
