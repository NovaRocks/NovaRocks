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

//! Per-role implementations. The writer owns the jobs, decisions and
//! original captures. These bindings carry no second execution state.

use crate::{
    delivery::ComputationReadyToken, diagnostics::rollup::QueryLifecycleConvergenceSnapshot,
    error::TaskExecutionError, filters::FilterOwner, send::job::ApplyPort,
    split::supply::SourceJobs, subscription::reader::Reader,
};
use novarocks_attempt::{effect::Publication, failure::HostFailureRef, input::ExecutorFact};
use novarocks_coordination_runtime::JobExecutor;
use novarocks_coordination_types::{
    AttemptActionId, AttemptConvergenceClosure, ExecutionFailureInput,
};
use novarocks_execution_types::{QueryExecutionId, TaskIdentity};
use std::sync::Arc;

/// Associated types keep opened sources and query materials in their
/// original representation through the installed writer and takeover.
pub trait Bindings: Send + Sync + Default + 'static {
    type Backend: ApplyPort;
    type Sources: SourceJobs;
    type Feedback: FilterOwner<Inquiry = <Self::Sources as SourceJobs>::Inquiry, Failure = TaskExecutionError>;
    type Originals: ReleaseOriginals;
    type Statement: StatementObservation;
    type Publication: Publish<Self::Statement>;
    type Reaper: Cleanup;
    type Lifecycle: Lifecycle;
    #[cfg(novarocks_dev_controls)]
    type Memory: MemoryObserver;
    #[cfg(novarocks_dev_controls)]
    type Control: ControlObserver;
    fn read(backend: &Self::Backend, reader: Reader) -> impl Future<Output = ()> + Send + 'static;
}

pub trait Cleanup: Send + Sync + 'static {
    fn data(&self) -> JobExecutor;
    fn monitor_cleanup(&self, query: Arc<str>, work: impl Future<Output = ()> + Send + 'static);
}
pub trait ReleaseOriginals: Default + Send + 'static {
    fn release(&mut self);
}
pub trait Lifecycle: Send + Sync + 'static {
    fn observes(&self, id: QueryExecutionId) -> bool;
    fn publish(&self, snapshot: QueryLifecycleConvergenceSnapshot);
}
#[cfg(novarocks_dev_controls)]
pub trait MemoryObserver: Send + Sync + 'static {
    fn observe(&self, facts: &novarocks_logical_execution::facts::LogicalFacts<'_>);
}
#[cfg(novarocks_dev_controls)]
pub trait ControlObserver: Send + Sync + 'static {
    fn terminal_split_progress(&self, status: &novarocks_execution_types::TaskStatus);
    fn panic_after_acceptance(&self, observation: &novarocks_attempt::input::OperationObservation);
}
pub trait StatementObservation: Clone + Send + Sync + 'static {
    fn close_operator_details(&self, id: QueryExecutionId);
    type Error: std::fmt::Display;
    fn counter_observation_closed(&self, id: QueryExecutionId) -> impl Future<Output = ()> + Send;
    fn close_unstarted_attempt(&self, id: QueryExecutionId) -> Result<(), Self::Error>;
    fn reject_create(&self, task: TaskIdentity) -> Result<(), Self::Error>;
    fn close_local_observation(&self, id: QueryExecutionId) -> Result<(), Self::Error>;
    fn close_attempt(
        &self,
        id: QueryExecutionId,
        closure: Arc<AttemptConvergenceClosure>,
    ) -> Result<(), Self::Error>;
}

pub struct PublicationResult {
    pub fact: ExecutorFact,
    pub cause: Option<(HostFailureRef, ExecutionFailureInput)>,
}
pub trait Publish<S>: Send + 'static {
    fn writer(&self) -> Option<&S>;
    fn note_unobserved_attempt(&mut self);
    fn register_computation_cut(
        &self,
        ready: ComputationReadyToken,
    ) -> Result<(), ExecutionFailureInput>;
    fn publish(&mut self, id: AttemptActionId, publication: &Publication) -> PublicationResult;
}
