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
        scan_inquiry::ScanInquiry,
    },
};

use novarocks_attempt::{
    failure::{AttemptFailure, HostFailureRef},
    start::PayloadRef,
};
use novarocks_coordination::filters::{self, FilterOwner};
use novarocks_coordination::split::supply::ScanAnswer;
use novarocks_execution_types::{DomainVersion, TaskIdentity, TaskOperationId};
use std::sync::Arc;

#[cfg(test)]
pub(crate) type FilterResult = filters::FilterResult<TaskExecutionError>;
pub(crate) type DynamicFilters = filters::DynamicFilters<Feedback>;
pub(crate) struct Feedback {
    transport: Arc<RpcTaskResultTransport>,
    feedback: Arc<RuntimeFilterFeedbackState>,
    #[cfg(novarocks_dev_controls)]
    observation: Option<crate::preparation_diagnostics::StatementObservationHandle>,
}
pub(crate) fn bind(
    pump: PayloadRef,
    transport: Arc<RpcTaskResultTransport>,
    feedback: Arc<RuntimeFilterFeedbackState>,
    #[cfg(novarocks_dev_controls)] observation: Option<
        crate::preparation_diagnostics::StatementObservationHandle,
    >,
) -> Arc<DynamicFilters> {
    DynamicFilters::new(
        pump,
        Feedback {
            transport,
            feedback,
            #[cfg(novarocks_dev_controls)]
            observation,
        },
    )
}
impl FilterOwner for Feedback {
    type Read = HostRead;
    type Inquiry = ScanInquiry;
    type Failure = TaskExecutionError;
    fn read(
        &self,
        operation: TaskOperationId,
        task: TaskIdentity,
        acknowledged: Option<DomainVersion>,
    ) -> impl Future<Output = Result<HostRead, DynamicFilterReadError>> + Send {
        self.transport
            .dynamic_filters_async(operation, task, acknowledged)
    }
    fn version(read: &HostRead) -> Option<DomainVersion> {
        read.version()
    }
    fn answer(&self, inquiry: &ScanInquiry) -> ScanAnswer {
        inquiry.answer(&self.feedback)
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
        Ok(())
    }
}

#[cfg(test)]
mod tests;

use novarocks_coordination::error::{TaskExecutionError, project_task_error};
