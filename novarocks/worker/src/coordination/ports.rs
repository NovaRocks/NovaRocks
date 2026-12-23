// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! The execution job owns the prepared Task through receiver retirement.
//! The writer only sees the nonblocking endpoints and the installation facts.
use crate::{
    HostRejection, PreparedTaskInstallation, TaskIngressRetirement, TaskPreparationView,
    TaskScanSourceIssuer,
};
use novarocks_execution::runtime::{task::ExecutionResult, task_control::TaskExecutionControl};
use novarocks_execution_types::{
    NodeExecutionRef, TaskCreationInput, TaskDescriptor, TaskDomainApplication, TaskDomainUpdate,
    TaskOperationId, TerminationDetail,
};
use novarocks_resource_api::stop::StopToken;
pub use novarocks_worker_decisions::node_execution::ExecutionOutcome;
use std::sync::Arc;
use tokio::sync::oneshot;

/// A single queue entry. All fields belong to the same admitted Task.
pub struct PreparationWork {
    #[cfg(novarocks_dev_controls)]
    pub read: super::publication::TaskStatusRead,
    pub descriptor: Arc<TaskDescriptor>,
    pub input: TaskCreationInput,
    pub view: TaskPreparationView,
    pub control: Arc<TaskExecutionControl>,
    pub scan_sources: TaskScanSourceIssuer,
    pub statistics: TaskStatisticsProducer,
    pub dynamic_filters: TaskDynamicFilterProducer,
    pub final_statistics: TaskStatisticsFinalizer,
}

/// Return partially installed resources to the job for blocking cleanup.
pub struct PreparationFailure {
    pub failure: HostRejection,
    pub cleanup: Option<Box<dyn FnOnce() + Send>>,
}

pub trait TaskPreparer: Send + Sync {
    fn prepare(
        self: Arc<Self>,
        work: PreparationWork,
        stop: &StopToken,
    ) -> Result<Arc<dyn PreparedTask>, PreparationFailure>;

    fn close_node_execution_admission(&self, node: NodeExecutionRef);
    fn abort_node_execution_admission(&self, node: NodeExecutionRef);
    fn forget_node_execution_admission(&self, node: NodeExecutionRef);
    fn retains_normal_close(&self, node: NodeExecutionRef) -> bool;
}

/// Produced only by the kernel's group-stop callback, including zero drivers.
pub type StoppedExecution = ExecutionResult<()>;

pub trait PreparedTask: Send + Sync {
    fn take_installation(&self) -> PreparedTaskInstallation;
    fn take_stopped(&self) -> oneshot::Receiver<StoppedExecution>;
    fn endpoints(&self) -> Arc<dyn TaskEndpoints>;
    fn start(&self);
    fn recover_activation(&self);
    fn finish_without_start(&self);
    fn notify_stop(&self, cause: TerminationDetail);
    fn retire_execution(&self, stopped: StoppedExecution) -> ExecutionOutcome;
    fn retire_receiver(&self, mode: TaskIngressRetirement) -> Result<(), HostRejection>;
}

/// Edge transitions run inline. Split and filter decoding runs in an apply job.
pub trait TaskEndpoints: Send + Sync {
    fn open_edges(
        &self,
        domain: &TaskDomainUpdate,
        operation: TaskOperationId,
    ) -> Result<TaskDomainApplication, HostRejection>;
    fn withdraw(
        &self,
        domain: &TaskDomainUpdate,
        operation: TaskOperationId,
    ) -> Result<TaskDomainApplication, HostRejection>;
    fn apply_splits(
        &self,
        domain: &TaskDomainUpdate,
        operation: TaskOperationId,
    ) -> Result<TaskDomainApplication, HostRejection>;
    fn apply_filter(
        &self,
        domain: &TaskDomainUpdate,
        operation: TaskOperationId,
    ) -> Result<TaskDomainApplication, HostRejection>;
}

pub use super::{
    dynamic_filters::{TaskDynamicFilterProducer, TaskDynamicFilterWriter},
    statistics::{TaskMemorySampler, TaskStatisticsFinalizer, TaskStatisticsProducer},
};
#[cfg(novarocks_dev_controls)]
impl PreparationWork {
    pub fn for_test(
        descriptor: Arc<TaskDescriptor>,
        input: TaskCreationInput,
        view: TaskPreparationView,
        control: Arc<TaskExecutionControl>,
    ) -> Self {
        let task = descriptor.identity();
        let sender = Arc::new(super::message::Sender::default());
        let (statistics, final_statistics) =
            TaskStatisticsProducer::new(task, sender.clone(), Arc::default());
        let (dynamic_filters, _) = TaskDynamicFilterProducer::new(task, sender);
        let scan_sources =
            TaskScanSourceIssuer::new(task.query_execution_id(), descriptor.task_key());
        Self {
            read: super::publication::TaskStatusRead(Arc::new(
                super::publication::TaskReadBinding::new(task),
            )),
            descriptor,
            input,
            view,
            control,
            scan_sources,
            statistics,
            dynamic_filters,
            final_statistics,
        }
    }
}
