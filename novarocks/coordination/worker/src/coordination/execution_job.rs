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

//! Register the original job before making its preparation visible.
mod control;
use super::{
    dynamic_filters::{TaskDynamicFilterProducer, TaskDynamicFilters},
    jobs::{ExecutionWaits, NodeJob},
    message::Sender,
    ports::{NodeTaskJobs, TaskJob, TaskJobFactory, TaskJobRequest, TaskReports},
    preparation::{PreparationDispatch, Queue},
    shared::JobHandoff,
    statistics::TaskStatisticsProducer,
};
use crate::{TaskExecutionPorts, TaskScanSourceIssuer, WorkerIngressResponsibility};
pub(crate) use control::Control;
pub use control::TaskSignals;
use novarocks_coordination_runtime::{JobExecutor, JobScope};
use novarocks_execution_types::{
    TaskCreationInput, TaskDescriptor,
    failure::{FailureClass, FailureFact, FailureProjection},
};
use std::sync::Arc;
use tokio::sync::oneshot;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Stage {
    Queued,
    Preparing,
    AwaitStart,
    Starting,
    Skipping,
    Running,
    Notifying,
    AwaitStopped,
    Retiring,
    AwaitRetirement,
    Removing,
    Disposing,
    Exited,
}

#[derive(Debug)]
pub struct ExecutionFault(pub &'static str);
impl std::fmt::Display for ExecutionFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for ExecutionFault {}
impl FailureProjection for ExecutionFault {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(
            FailureClass::Invariant,
            crate::failure_reason::WorkerFailureReason::NodeExecutionWorkUnresolved.reason(),
        )
    }
}

#[derive(Clone)]
pub(crate) struct ExecutionService {
    pub queue: Arc<Queue>,
    pub factory: Arc<dyn TaskJobFactory>,
    pub ports: Arc<TaskExecutionPorts>,
    pub executor: JobExecutor,
    pub handoff: JobHandoff,
}
pub(crate) struct Execution {
    pub control: Arc<Control>,
    pub statistics: TaskStatisticsProducer,
    pub filters: TaskDynamicFilters,
    pub waits: ExecutionWaits,
}
pub(crate) struct Accepted {
    #[cfg(novarocks_dev_controls)]
    pub binding: Arc<super::publication::TaskReadBinding>,
    pub descriptor: Arc<TaskDescriptor>,
    pub input: TaskCreationInput,
    pub ingress: WorkerIngressResponsibility,
    pub bytes: u64,
}
impl ExecutionService {
    pub fn accept(
        &self,
        sender: &Arc<Sender>,
        node: &dyn NodeTaskJobs,
        jobs: &mut JobScope<NodeJob, ()>,
        accepted: Accepted,
    ) -> Result<Execution, novarocks_worker_decisions::node_execution::CoreError> {
        let Accepted {
            #[cfg(novarocks_dev_controls)]
            binding,
            descriptor,
            input,
            ingress,
            bytes,
        } = accepted;
        let task = descriptor.identity();
        let signals = TaskSignals::new(
            task,
            self.ports.local_activity().task(task),
            self.queue.clone(),
        );
        // A factory panic or a closed job scope leaves no join to collect.
        // End the local record here until registration transfers that duty.
        struct Registration<'a>(Option<&'a TaskSignals>);
        impl Drop for Registration<'_> {
            fn drop(&mut self) {
                if let Some(signals) = self.0 {
                    signals.finished();
                }
            }
        }
        let mut registration = Registration(Some(&signals));
        let measurements = Arc::<
            novarocks_execution::runtime::task_measurements::TaskExecutionMeasurements,
        >::default();
        let (statistics, final_statistics) =
            TaskStatisticsProducer::new(task, sender.clone(), measurements.clone());
        let (dynamic_filters, filters) = TaskDynamicFilterProducer::new(task, sender.clone());
        let (start, permission) = oneshot::channel();
        let (stopped, ack) = oneshot::channel();
        let (retirement, mode) = oneshot::channel();
        let TaskJob {
            control: port,
            run,
            prepare,
        } = node.job(TaskJobRequest {
            #[cfg(novarocks_dev_controls)]
            read: super::publication::TaskStatusRead(binding),
            scan_sources: TaskScanSourceIssuer::new(
                task.query_execution_id(),
                descriptor.task_key(),
            ),
            descriptor,
            input,
            ingress,
            signals: signals.clone(),
            reports: TaskReports {
                task,
                sender: sender.clone(),
            },
            executor: self.executor.clone(),
            handoff: self.handoff.clone(),
            permission,
            stopped: ack,
            retirement: mode,
            statistics: statistics.clone(),
            final_statistics,
            dynamic_filters,
            measurements: measurements.clone(),
        });
        if let Err((_, job)) = jobs.spawn(&self.executor, NodeJob::Execute(task), run) {
            // The scope never took custody. Return the sealed materials to
            // their original receiver before handing the node back to supervision.
            prepare(PreparationDispatch::Closed);
            drop(job);
            return Err(novarocks_worker_decisions::node_execution::CoreError::IllegalFact);
        }
        registration.0 = None;
        drop(registration);
        let control = Arc::new(Control {
            signals,
            port,
            measurements,
        });
        self.queue.enqueue(task, bytes, prepare);
        Ok(Execution {
            control,
            statistics,
            filters,
            waits: ExecutionWaits {
                start: Some(start),
                stopped: Some(stopped),
                retirement: Some(retirement),
            },
        })
    }
}
#[cfg(test)]
pub(crate) mod tests;

#[cfg(novarocks_dev_controls)]
pub(crate) mod probe;
