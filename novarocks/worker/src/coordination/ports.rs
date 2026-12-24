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
pub use novarocks_execution::runtime::task::handle::StartOutcome;
use novarocks_execution::runtime::{task::ExecutionResult, task_control::TaskExecutionControl};
use novarocks_execution_types::{
    NodeExecutionRef, TaskCreationInput, TaskDescriptor, TaskDomainApplication, TaskDomainUpdate,
    TaskOperationId, TerminationDetail,
};
use novarocks_resource_api::stop::StopToken;
pub use novarocks_worker_decisions::node_execution::ExecutionOutcome;
use std::{
    sync::Arc,
    task::{Context, Poll, Waker},
};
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
    /// Wakes the execution job. Every resource that this preparation leaves
    /// behind registers this waker for its exit.
    pub exit_wake: Waker,
}

/// The execution job submits the failure, then advances the rollback.
pub struct PreparationFailure {
    pub failure: HostRejection,
    pub rollback: Option<Box<dyn PreparationRollback>>,
}

/// Resources of a failed preparation. Each poll runs on a blocking thread,
/// which the job gives back while the rollback waits.
pub trait PreparationRollback: Send {
    fn poll_rollback(&mut self, cx: &mut Context<'_>) -> Poll<()>;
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
    fn start(&self) -> StartOutcome;
    fn finish_without_start(&self);
    /// Advance the runners that the executor did not take, also after a
    /// panicked start. The group stops when the last one has left.
    fn poll_unstarted(&self, cx: &mut Context<'_>) -> Poll<()>;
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
        exit_wake: Waker,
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
            exit_wake,
        }
    }
}

/// Drives an exit on the calling thread, for tests without an execution job.
#[cfg(novarocks_dev_controls)]
#[derive(Default)]
pub struct ThreadExitWake {
    woken: std::sync::Mutex<bool>,
    changed: std::sync::Condvar,
}
#[cfg(novarocks_dev_controls)]
impl std::task::Wake for ThreadExitWake {
    fn wake(self: Arc<Self>) {
        *self.woken.lock().unwrap() = true;
        self.changed.notify_one();
    }
}
#[cfg(novarocks_dev_controls)]
impl ThreadExitWake {
    pub fn drive(self: &Arc<Self>, mut poll: impl FnMut(&mut Context<'_>) -> Poll<()>) {
        let waker = Waker::from(self.clone());
        while poll(&mut Context::from_waker(&waker)).is_pending() {
            let woken = self.woken.lock().unwrap();
            *self.changed.wait_while(woken, |woken| !*woken).unwrap() = false;
        }
    }
}
