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

//! Apply the single writer's change under the original Task execution.
use crate::{HostRejection, TaskExecutionHost};
use novarocks_execution_types::{
    TaskDescriptor, TaskDomainApplication, TaskDomainUpdate, TaskFailureCategory, TaskOperationId,
    operation::DomainFailureOutcome,
};
use novarocks_worker_decisions::domain::TaskDomainInput;

pub(crate) fn apply_change(
    host: &dyn TaskExecutionHost,
    descriptor: &TaskDescriptor,
    original: &TaskDomainUpdate,
    change: &TaskDomainInput,
    operation: TaskOperationId,
) -> Result<TaskDomainApplication, HostRejection> {
    let delta;
    let update = match change {
        TaskDomainInput::Open { edges } => {
            delta = TaskDomainUpdate::OpenExchangeEdges {
                edges: edges.clone(),
            };
            &delta
        }
        TaskDomainInput::Close { destinations } => {
            delta = TaskDomainUpdate::CloseExchangeDestination {
                destinations: destinations.clone(),
            };
            &delta
        }
        TaskDomainInput::Split { .. } | TaskDomainInput::Filter { .. } => original,
    };
    host.apply_task_domain(descriptor, update, operation)
}

pub(crate) fn failure_outcome(rejection: &HostRejection) -> DomainFailureOutcome {
    match rejection.category() {
        TaskFailureCategory::ResourceExhausted => DomainFailureOutcome::ResourceExhausted,
        TaskFailureCategory::Protocol
        | TaskFailureCategory::Unsupported
        | TaskFailureCategory::Exchange
        | TaskFailureCategory::Execution
        | TaskFailureCategory::Internal => DomainFailureOutcome::InvalidStateOrRequest,
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn domain_projection_execution_host_source_survives_the_domain_boundary() {
        use novarocks_execution::runtime::task::ExecutionFailure;
        use novarocks_execution_types::{OperationOutcome, TaskFailureCategory};
        use std::error::Error;
        let original =
            ExecutionFailure::from(novarocks_functions::KernelFailure::ResourceExhausted);
        let host =
            crate::HostRejection::from_domain(TaskFailureCategory::ResourceExhausted, original);
        let original_pointer = host
            .source()
            .unwrap()
            .downcast_ref::<ExecutionFailure>()
            .unwrap()
            .cause() as *const _;
        assert_eq!(
            super::failure_outcome(&host).outcome(),
            OperationOutcome::ResourceExhausted
        );
        let _failure = host.operation_failure();
        let returned = host;
        assert_eq!(returned.category(), TaskFailureCategory::ResourceExhausted);
        let actual_pointer = returned
            .source()
            .unwrap()
            .downcast_ref::<ExecutionFailure>()
            .unwrap()
            .cause() as *const _;
        assert_eq!(
            actual_pointer, original_pointer,
            "same retained source, not a diagnostic reconstruction"
        );
    }
}
