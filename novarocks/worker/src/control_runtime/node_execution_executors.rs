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

//! Separate pools for Context materialization and control notifications.
//! Physical disposal runs on the Task lifecycle pool so it cannot block
//! replies for the same fairness group. Only actual returns prove exit.

use super::{
    actors::WorkerActor,
    host_executor::{
        HostExecutorHandle, HostExecutorLimits, HostExecutorPair, HostPairShutdownError,
        HostShutdownError, HostSubmitError,
    },
    node_execution_host::task_io::TaskIoHostJob,
    node_execution_host_jobs::{NodeExecutionHostJob, NodeExecutionHostJobs},
    preparation::{HostFairnessGroup, QueuedPreparation},
    task_capacity::TaskCapacitySignal,
};
use novarocks_control_runtime::{actor_turn::ActorRuntime, transaction::RuntimeError};
use novarocks_control_runtime_core::identity::{ActorId, ScopeId, WorkId};

#[expect(
    clippy::large_enum_variant,
    reason = "A full pool returns the original NodeExecution job for resubmission without allocating a box on every attempt."
)]
enum Queued {
    NodeExecution(NodeExecutionHostJob),
    // Control replies and stop notifications stay independent of preparation
    // and physical disposal of Task and NodeExecution resources.
    TaskControl(Box<TaskIoHostJob>),
}
impl Queued {
    fn into_node_execution(self) -> NodeExecutionHostJob {
        let Self::NodeExecution(job) = self else {
            unreachable!("only NodeExecution jobs enter the materialization pool")
        };
        job
    }
}
impl QueuedPreparation for Queued {
    fn queue_key(&self) -> (ScopeId, WorkId) {
        match self {
            Self::NodeExecution(job) => job.queue_key(),
            Self::TaskControl(job) => job.queue_key(),
        }
    }
    fn fairness_group(&self, scope: ScopeId) -> HostFairnessGroup {
        match self {
            Self::NodeExecution(job) => job.fairness_group(scope),
            Self::TaskControl(job) => job.fairness_group(scope),
        }
    }
}
fn run(original: Queued) {
    match original {
        Queued::NodeExecution(job) => job.run_on_host(),
        Queued::TaskControl(job) => job.run_on_host(),
    }
}

#[derive(Debug)]
pub(crate) enum NodeExecutionExecutorStartError {
    AlreadyStarted,
    Spawn(std::io::Error),
}
impl std::fmt::Display for NodeExecutionExecutorStartError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AlreadyStarted => {
                f.write_str("NodeExecution host executors have already started")
            }
            Self::Spawn(error) => {
                write!(
                    f,
                    "NodeExecution host executor thread could not start: {error}"
                )
            }
        }
    }
}
impl std::error::Error for NodeExecutionExecutorStartError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::AlreadyStarted => None,
            Self::Spawn(error) => Some(error),
        }
    }
}

#[must_use = "A partial startup retains its actual physical workers and queues"]
pub(crate) struct NodeExecutionExecutorStartRefusal {
    pub error: NodeExecutionExecutorStartError,
    pub owner: Option<Box<NodeExecutionExecutors>>,
}
impl std::fmt::Debug for NodeExecutionExecutorStartRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodeExecutionExecutorStartRefusal")
            .field("error", &self.error)
            .field("retains_owner", &self.owner.is_some())
            .finish()
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum NodeExecutionSubmitError {
    WrongOwner,
    StopRequired,
    Runtime(RuntimeError),
    Host(HostSubmitError),
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum NodeExecutionExecutorShutdownError {
    Materialization(HostShutdownError),
    Cleanup(HostShutdownError),
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum NodeExecutionCancelError {
    WrongOwner,
    StopRequired,
    Runtime(RuntimeError),
    Queue(novarocks_control_runtime_core::fair_queue::FairQueueError),
}

#[must_use = "NodeExecution producers drain before closing and joining these original pools"]
pub(crate) struct NodeExecutionExecutors {
    runtime: ActorRuntime<WorkerActor>,
    control: ActorId,
    pools: HostExecutorPair<Queued>,
    capacity: TaskCapacitySignal,
}
impl NodeExecutionExecutors {
    /// Called by the registered Service before publishing a request facade.
    /// Composition supplies actual bounded queue and worker windows. A busy
    /// queue retains the original Context job; directory size grants no slot.
    pub(super) fn start(
        runtime: ActorRuntime<WorkerActor>,
        control: ActorId,
        materialization: HostExecutorLimits,
        cleanup: HostExecutorLimits,
        capacity: TaskCapacitySignal,
    ) -> Result<Self, NodeExecutionExecutorStartRefusal> {
        match HostExecutorPair::start_with_waker(materialization, cleanup, run, capacity.waker()) {
            Ok(pools) => Ok(Self {
                runtime,
                control,
                pools,
                capacity,
            }),
            Err((error, pools)) => Err(NodeExecutionExecutorStartRefusal {
                error: NodeExecutionExecutorStartError::Spawn(error),
                owner: Some(Box::new(Self {
                    runtime,
                    control,
                    pools,
                    capacity,
                })),
            }),
        }
    }
    /// A partially started owner never yields an operational pair of handles.
    pub(crate) fn handles(&self) -> Option<NodeExecutionExecutorHandles> {
        let (materialization, cleanup) = self.pools.handles()?;
        Some(NodeExecutionExecutorHandles {
            runtime: self.runtime.clone(),
            control: self.control,
            materialization,
            cleanup,
            capacity: self.capacity.clone(),
        })
    }
    /// Caller has first drained the real Context scopes and producer leases.
    /// Cleanup stays open while the original materialization pool joins. A
    /// failed join returns every remaining physical owner rather than Drop.
    pub(crate) fn shutdown(self) -> Result<(), (NodeExecutionExecutorShutdownError, Self)> {
        let Self {
            runtime,
            control,
            pools,
            capacity,
        } = self;
        pools.shutdown().map_err(|(error, pools)| {
            let error = match error {
                HostPairShutdownError::Ordinary(error) => {
                    NodeExecutionExecutorShutdownError::Materialization(error)
                }
                HostPairShutdownError::Cleanup(error) => {
                    NodeExecutionExecutorShutdownError::Cleanup(error)
                }
            };
            (
                error,
                Self {
                    runtime,
                    control,
                    pools,
                    capacity,
                },
            )
        })
    }
}
#[derive(Clone)]
pub(crate) struct NodeExecutionExecutorHandles {
    runtime: ActorRuntime<WorkerActor>,
    control: ActorId,
    materialization: HostExecutorHandle<Queued>,
    cleanup: HostExecutorHandle<Queued>,
    capacity: TaskCapacitySignal,
}
impl NodeExecutionExecutorHandles {
    #[cfg(test)]
    pub(crate) fn original_materialization_queue_snapshot(
        &self,
    ) -> Result<
        Option<super::preparation::PreparationQueueSnapshot>,
        super::preparation::PreparationQueueSnapshotError,
    > {
        self.materialization.try_preparation_snapshot()
    }
    pub(crate) fn capacity_signal(&self) -> &TaskCapacitySignal {
        &self.capacity
    }
    pub(super) fn accepts_owner(&self, owner: &NodeExecutionHostJobs) -> bool {
        owner.belongs_to(&self.runtime, self.control)
    }
    pub(super) fn try_submit_task_control(
        &self,
        job: TaskIoHostJob,
        group: HostFairnessGroup,
    ) -> Result<(), (HostSubmitError, TaskIoHostJob)> {
        self.cleanup
            .try_submit_for_group(Queued::TaskControl(Box::new(job)), group)
            .map_err(|(error, original)| {
                let Queued::TaskControl(job) = original else {
                    unreachable!("submission returns the original Task control job")
                };
                (error, *job)
            })
    }
    pub(crate) fn try_submit(
        &self,
        job: NodeExecutionHostJob,
        lifecycle: Option<&HostExecutorHandle<TaskIoHostJob>>,
    ) -> Result<(), (NodeExecutionSubmitError, NodeExecutionHostJob)> {
        if !job.belongs_to(&self.runtime, self.control) {
            return Err((NodeExecutionSubmitError::WrongOwner, job));
        }
        // One job per fairness group may run at a time. Scheduling R/H on
        // the control queue would put even the original Release wake behind
        // a slow destructor. Use the same physical disposal pool as Tasks.
        if !job.is_materialization() {
            let Some(pool) = lifecycle else {
                return Err((NodeExecutionSubmitError::WrongOwner, job));
            };
            return pool
                .try_submit(TaskIoHostJob::DisposeNodeExecution(Box::new(job)))
                .map_err(|(error, original)| {
                    let TaskIoHostJob::DisposeNodeExecution(job) = original else {
                        unreachable!("same original NodeExecution disposal")
                    };
                    (NodeExecutionSubmitError::Host(error), *job)
                });
        }
        self.materialization
            .try_submit(Queued::NodeExecution(job))
            .map_err(|(error, original)| {
                (
                    NodeExecutionSubmitError::Host(error),
                    original.into_node_execution(),
                )
            })
    }
    /// An already stopped queued M can leave a saturated ordinary pool without
    /// running business I/O. The monotonic actual Scope gate qualifies this
    /// transfer; the original role still returns its captures and report.
    pub(crate) fn try_submit_stopped(
        &self,
        job: NodeExecutionHostJob,
    ) -> Result<(), (NodeExecutionSubmitError, NodeExecutionHostJob)> {
        if !job.belongs_to(&self.runtime, self.control) {
            return Err((NodeExecutionSubmitError::WrongOwner, job));
        }
        if job.is_materialization() {
            match job.scope_stopped() {
                Ok(true) => {}
                Ok(false) => return Err((NodeExecutionSubmitError::StopRequired, job)),
                Err(error) => return Err((NodeExecutionSubmitError::Runtime(error), job)),
            }
        }
        self.cleanup
            .try_submit(Queued::NodeExecution(job))
            .map_err(|(error, original)| {
                (
                    NodeExecutionSubmitError::Host(error),
                    original.into_node_execution(),
                )
            })
    }
    /// The actual Context owner supplies its still-counted original Work key.
    /// Refusal returns the same queued job; cancellation alone proves no exit.
    pub(crate) fn cancel_materialization(
        &self,
        owner: &NodeExecutionHostJobs,
    ) -> Result<NodeExecutionHostJob, NodeExecutionCancelError> {
        if !owner.belongs_to(&self.runtime, self.control) {
            return Err(NodeExecutionCancelError::WrongOwner);
        }
        if !owner
            .scope_stopped()
            .map_err(NodeExecutionCancelError::Runtime)?
        {
            return Err(NodeExecutionCancelError::StopRequired);
        }
        let (scope, work) = owner.materialization_key();
        self.materialization
            .cancel_queued(scope, work)
            .map(Queued::into_node_execution)
            .map_err(NodeExecutionCancelError::Queue)
    }
}
