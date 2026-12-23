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
pub use novarocks_worker_decisions::node::ExecutionOutcome;
use std::sync::Arc;
use tokio::sync::oneshot;

/// A single queue entry. All fields belong to the same admitted Task.
pub struct PreparationWork {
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

// The shared compiler can receive either producer until the production switch.
// Both paths retain their original producer, callbacks and seal authority.
use super::{dynamic_filters as filters, statistics as stats};
use crate::control_runtime::{
    dynamic_filters as original_filters, operator_stats as original_stats,
};
use crate::{
    DynamicFilterSubmission, StatisticsSubmission, TaskDynamicFilterCommittedNotice,
    TaskTerminalStatistics,
};
use novarocks_execution::runtime::profile::RuntimeProfileTree;
use novarocks_execution_types::{
    CodecOwnedContent, DomainVersion, SplitProgressSnapshot, TaskIdentity, TaskResourceFacts,
};
#[derive(Clone)]
pub enum TaskStatisticsProducer {
    Original(original_stats::TaskStatisticsProducer),
    Job(stats::TaskStatisticsProducer),
}
impl From<original_stats::TaskStatisticsProducer> for TaskStatisticsProducer {
    fn from(producer: original_stats::TaskStatisticsProducer) -> Self {
        Self::Original(producer)
    }
}
impl From<stats::TaskStatisticsProducer> for TaskStatisticsProducer {
    fn from(producer: stats::TaskStatisticsProducer) -> Self {
        Self::Job(producer)
    }
}
impl TaskStatisticsProducer {
    pub fn identity(&self) -> TaskIdentity {
        match self {
            Self::Original(p) => p.identity(),
            Self::Job(p) => p.identity(),
        }
    }
    pub fn bind_split_sampler(
        &self,
        sampler: impl Fn() -> SplitProgressSnapshot + Send + Sync + 'static,
    ) {
        match self {
            Self::Original(p) => p.bind_split_sampler(sampler),
            Self::Job(p) => p.bind_split_sampler(sampler),
        }
    }
    pub(crate) fn initial_split_progress(&self) -> SplitProgressSnapshot {
        match self {
            Self::Original(p) => p.initial_split_progress(),
            Self::Job(p) => p.initial_split_progress(),
        }
    }
    pub fn memory_sampler(&self) -> Option<TaskMemorySampler> {
        match self {
            Self::Original(p) => p.memory_sampler().map(Into::into),
            Self::Job(p) => p.memory_sampler().map(Into::into),
        }
    }
    pub fn submit(&self, snapshot: TaskTerminalStatistics) -> StatisticsSubmission {
        match self {
            Self::Original(p) => p.submit(snapshot),
            Self::Job(p) => p.submit(snapshot),
        }
    }
    pub fn sample_execution(
        &self,
        operators: Option<TaskTerminalStatistics>,
    ) -> StatisticsSubmission {
        match self {
            Self::Original(p) => p.sample_execution(operators),
            Self::Job(p) => p.sample_execution(operators),
        }
    }
}
pub enum TaskStatisticsFinalizer {
    Original(original_stats::TaskStatisticsFinalizer),
    Job(stats::TaskStatisticsFinalizer),
}
impl From<original_stats::TaskStatisticsFinalizer> for TaskStatisticsFinalizer {
    fn from(producer: original_stats::TaskStatisticsFinalizer) -> Self {
        Self::Original(producer)
    }
}
impl From<stats::TaskStatisticsFinalizer> for TaskStatisticsFinalizer {
    fn from(producer: stats::TaskStatisticsFinalizer) -> Self {
        Self::Job(producer)
    }
}
impl TaskStatisticsFinalizer {
    pub fn identity(&self) -> TaskIdentity {
        match self {
            Self::Original(p) => p.identity(),
            Self::Job(p) => p.identity(),
        }
    }
    pub fn seal_for_terminal(
        self,
        snapshot: Option<TaskTerminalStatistics>,
    ) -> Option<TaskTerminalStatistics> {
        match self {
            Self::Original(p) => p.seal_for_terminal(snapshot),
            Self::Job(p) => p.seal_for_terminal(snapshot),
        }
    }
    pub fn seal_with_profile_diagnostics(
        self,
        profile: Option<&RuntimeProfileTree>,
    ) -> (
        Option<TaskTerminalStatistics>,
        Option<TaskResourceFacts>,
        SplitProgressSnapshot,
    ) {
        match self {
            Self::Original(p) => p.seal_with_profile_diagnostics(profile),
            Self::Job(p) => p.seal_with_profile_diagnostics(profile),
        }
    }
}
#[derive(Clone)]
pub enum TaskMemorySampler {
    Original(original_stats::TaskMemorySampler),
    Job(stats::TaskMemorySampler),
}
impl From<original_stats::TaskMemorySampler> for TaskMemorySampler {
    fn from(producer: original_stats::TaskMemorySampler) -> Self {
        Self::Original(producer)
    }
}
impl From<stats::TaskMemorySampler> for TaskMemorySampler {
    fn from(producer: stats::TaskMemorySampler) -> Self {
        Self::Job(producer)
    }
}
impl TaskMemorySampler {
    pub(crate) fn sample(&self) {
        match self {
            Self::Original(p) => p.sample(),
            Self::Job(p) => p.sample(),
        }
    }
}
pub enum TaskDynamicFilterProducer {
    Original(original_filters::TaskDynamicFilterProducer),
    Job(filters::TaskDynamicFilterProducer),
}
impl From<original_filters::TaskDynamicFilterProducer> for TaskDynamicFilterProducer {
    fn from(producer: original_filters::TaskDynamicFilterProducer) -> Self {
        Self::Original(producer)
    }
}
impl From<filters::TaskDynamicFilterProducer> for TaskDynamicFilterProducer {
    fn from(producer: filters::TaskDynamicFilterProducer) -> Self {
        Self::Job(producer)
    }
}
impl TaskDynamicFilterProducer {
    pub fn identity(&self) -> TaskIdentity {
        match self {
            Self::Original(p) => p.identity(),
            Self::Job(p) => p.identity(),
        }
    }
    pub fn writer(&self) -> TaskDynamicFilterWriter {
        match self {
            Self::Original(p) => p.writer().into(),
            Self::Job(p) => p.writer().into(),
        }
    }
}
#[derive(Clone)]
pub enum TaskDynamicFilterWriter {
    Original(original_filters::TaskDynamicFilterWriter),
    Job(filters::TaskDynamicFilterWriter),
}
impl From<original_filters::TaskDynamicFilterWriter> for TaskDynamicFilterWriter {
    fn from(producer: original_filters::TaskDynamicFilterWriter) -> Self {
        Self::Original(producer)
    }
}
impl From<filters::TaskDynamicFilterWriter> for TaskDynamicFilterWriter {
    fn from(producer: filters::TaskDynamicFilterWriter) -> Self {
        Self::Job(producer)
    }
}
impl TaskDynamicFilterWriter {
    pub fn identity(&self) -> Option<TaskIdentity> {
        match self {
            Self::Original(p) => p.identity(),
            Self::Job(p) => p.identity(),
        }
    }
    pub fn submit(
        &self,
        version: DomainVersion,
        domains: u32,
        payload: Arc<dyn CodecOwnedContent>,
        notice: Option<Box<dyn TaskDynamicFilterCommittedNotice>>,
    ) -> DynamicFilterSubmission {
        match self {
            Self::Original(p) => p.submit(version, domains, payload, notice),
            Self::Job(p) => p.submit(version, domains, payload, notice),
        }
    }
}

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
            stats::TaskStatisticsProducer::new(task, sender.clone(), Arc::default());
        let (dynamic_filters, _) = filters::TaskDynamicFilterProducer::new(task, sender);
        let scan_sources =
            TaskScanSourceIssuer::new(task.query_execution_id(), descriptor.task_key());
        Self {
            descriptor,
            input,
            view,
            control,
            scan_sources,
            statistics: statistics.into(),
            dynamic_filters: dynamic_filters.into(),
            final_statistics: final_statistics.into(),
        }
    }
}
