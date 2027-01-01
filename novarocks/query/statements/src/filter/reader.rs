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

use novarocks_coordination::filters::{
    DynamicFilterReadError, FilterRead as HostRead, FilterReadPort,
};
#[cfg(novarocks_dev_controls)]
use std::sync::atomic::{AtomicBool, Ordering};

use crate::filter::{
    feedback::{RuntimeFilterFeedbackAdmission, RuntimeFilterFeedbackState},
    scan_inquiry::ScanInquiry,
};

use novarocks_attempt::{
    failure::{AttemptFailure, HostFailureRef},
    start::PayloadRef,
};
use novarocks_coordination::filters::{self, FilterOwner};
use novarocks_coordination::split::supply::ScanAnswer;
use novarocks_coordination_types::MonotonicClock;
use novarocks_execution_types::{DomainVersion, TaskIdentity, TaskOperationId};
use std::sync::Arc;

pub struct Feedback<T> {
    #[cfg(novarocks_dev_controls)]
    read_started: AtomicBool,
    transport: Arc<T>,
    feedback: Arc<RuntimeFilterFeedbackState>,
    /// The timeline that also bounds the first waits of the scans.
    clock: Arc<dyn MonotonicClock>,
    #[cfg(novarocks_dev_controls)]
    observation: Option<crate::preparation_diagnostics::StatementObservationHandle>,
}
pub fn bind<T: FilterReadPort>(
    pump: PayloadRef,
    transport: Arc<T>,
    feedback: Arc<RuntimeFilterFeedbackState>,
    clock: Arc<dyn MonotonicClock>,
    #[cfg(novarocks_dev_controls)] observation: Option<
        crate::preparation_diagnostics::StatementObservationHandle,
    >,
) -> Arc<filters::DynamicFilters<Feedback<T>>> {
    #[cfg(novarocks_dev_controls)]
    if observation.is_some() {
        feedback.observe_publishers();
    }
    filters::DynamicFilters::new(
        pump,
        Feedback {
            #[cfg(novarocks_dev_controls)]
            read_started: AtomicBool::new(false),
            transport,
            feedback,
            clock,
            #[cfg(novarocks_dev_controls)]
            observation,
        },
    )
}
impl<T: FilterReadPort> FilterOwner for Feedback<T> {
    type Read = HostRead;
    type Inquiry = ScanInquiry;
    type Failure = TaskExecutionError;
    async fn read(
        &self,
        operation: TaskOperationId,
        task: TaskIdentity,
        acknowledged: Option<DomainVersion>,
    ) -> Result<HostRead, DynamicFilterReadError> {
        // Hold only the selected read job. Other Task reads and the writer keep running.
        #[cfg(novarocks_dev_controls)]
        if let Some(observer) = &self.observation
            && !self.read_started.swap(true, Ordering::AcqRel)
            && let Some(hold) = observer.selected_work_hold()
            && let Err(error) = hold.wait(novarocks_dev_controls::HOLD_FEEDBACK_READ).await
        {
            return Err(DynamicFilterReadError::Refused(error));
        }
        self.transport
            .dynamic_filters_async(operation, task, acknowledged)
            .await
    }
    fn version(read: &HostRead) -> Option<DomainVersion> {
        read.version().filter(|_| !read.feedback().is_empty())
    }
    fn answer(&self, inquiry: &ScanInquiry) -> ScanAnswer {
        inquiry.answer()
    }
    fn refused(detail: String) -> TaskExecutionError {
        TaskExecutionError::Schedule(detail)
    }
    fn project(id: HostFailureRef, error: &TaskExecutionError) -> AttemptFailure {
        project_task_error(id, error)
    }
    fn close(&self) {
        self.feedback.close()
    }
    fn admit_read(&self, task: TaskIdentity, read: HostRead) -> Result<(), TaskExecutionError> {
        for value in read.feedback() {
            let admitted = self
                .feedback
                .admit_task_feedback_from(value, task, || self.clock.now());
            #[cfg(novarocks_dev_controls)]
            if let (Err(error), Some(observer)) = (&admitted, &self.observation) {
                use crate::filter::feedback::FeedbackAdmissionError;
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

#[cfg(any(test, feature = "test-support"))]
impl<T> Feedback<T> {
    pub fn state(&self) -> &RuntimeFilterFeedbackState {
        &self.feedback
    }
}

use novarocks_coordination::error::{TaskExecutionError, project_task_error};
