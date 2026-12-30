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

//! Drive one real job with explicit writer replies in execution tests.
use super::super::{
    message::{Inbox, NodeMessage},
    preparation::Pool,
};
use super::*;
use crate::{TaskIngressRetirement, TaskPreparationLimits};
use novarocks_execution_types::{
    CancelReason, ExchangeTopology, FrozenBytes, TaskConclusion, TaskIdentity, TerminationDetail,
};
use std::num::NonZeroUsize;
use tokio::sync::oneshot;

#[derive(Debug)]
pub enum JobEvent {
    Installed,
    ReadyToRun,
    Proposals,
    DriversStopped,
    ExecutionOutcome,
}

pub struct JobProbe {
    pool: Pool,
    node: Arc<dyn NodeTaskJobs>,
    pub start: Option<oneshot::Sender<()>>,
    pub stopped: Option<oneshot::Sender<()>>,
    pub retirement: Option<oneshot::Sender<TaskIngressRetirement>>,
    inbox: Inbox,
    execution: Execution,
    jobs: JobScope<NodeJob, ()>,
}
impl JobProbe {
    pub fn new(
        factory: Arc<dyn crate::TaskJobFactory>,
        task: TaskIdentity,
        ports: Arc<TaskExecutionPorts>,
        ingress: WorkerIngressResponsibility,
        paused: bool,
    ) -> Self {
        let pool = Pool::start(TaskPreparationLimits::try_new(1).unwrap()).unwrap();
        pool.queue.pause(paused);
        ports
            .local_activity()
            .bind_node(|| crate::MonotonicInstant::ORIGIN, || {});
        let service = ExecutionService {
            queue: pool.queue.clone(),
            ports,
            executor: JobExecutor::data(tokio::runtime::Handle::current()),
            handoff: Arc::new(|_| panic!("lost step")),
        };
        let mut jobs = JobScope::new(|_| {});
        let inbox = Inbox::default();
        let node = factory.for_node(crate::DeliveryReporter::new(&inbox.sender));
        let mut execution = service
            .accept(
                &inbox.sender,
                node.as_ref(),
                &mut jobs,
                Accepted {
                    #[cfg(novarocks_dev_controls)]
                    binding: Arc::new(crate::coordination::publication::TaskReadBinding::new(task)),
                    bytes: 712,
                    info_update_interval: std::time::Duration::from_secs(3),
                    descriptor: Arc::new(TaskDescriptor::new(
                        task,
                        novarocks_cluster_types::testkit::coordinator_process_id(),
                        NonZeroUsize::MIN,
                        ExchangeTopology::default(),
                    )),
                    input: TaskCreationInput::new(FrozenBytes::freeze_encoded(vec![1])),
                    ingress,
                },
            )
            .unwrap();
        Self {
            node,
            pool,
            start: execution.waits.start.take(),
            stopped: execution.waits.stopped.take(),
            retirement: execution.waits.retirement.take(),
            inbox,
            execution,
            jobs,
        }
    }
    pub fn node(&self) -> &dyn NodeTaskJobs {
        self.node.as_ref()
    }
    pub fn control(&self) -> &Arc<dyn crate::TaskControl> {
        &self.execution.control.port
    }
    pub fn next_delivery(&mut self) -> novarocks_worker_decisions::proposal_summary::Proposal {
        self.inbox.mark_batch();
        let Some(NodeMessage::DeliveryFailed { failure }) = self.inbox.next_in_batch() else {
            panic!("expected a delivery failure")
        };
        *failure
    }
    pub fn close_inbox(&mut self) {
        self.inbox.close();
    }
    pub fn stop(&self) {
        self.execution.control.publish(
            1,
            TaskConclusion::Terminated(TerminationDetail::Canceled(
                CancelReason::UpstreamNoLongerNeeded,
            )),
            None,
        );
        self.execution.control.signal()
    }
    pub async fn event(&mut self) -> JobEvent {
        loop {
            if let Some(message) = self.inbox.next_in_batch() {
                return match message {
                    // Samples come at any time and are no step of the job.
                    NodeMessage::SnapshotReady { .. } => continue,
                    NodeMessage::Installed { .. } => JobEvent::Installed,
                    NodeMessage::ReadyToRun { .. } => JobEvent::ReadyToRun,
                    NodeMessage::Proposals { .. } => JobEvent::Proposals,
                    NodeMessage::DriversStopped { .. } => JobEvent::DriversStopped,
                    NodeMessage::ExecutionOutcome { .. } => JobEvent::ExecutionOutcome,
                    _ => panic!("unexpected execution event"),
                };
            }
            self.inbox.ready().await;
            self.inbox.mark_batch();
        }
    }
    pub fn usage(&self) -> crate::PreparationUsage {
        self.pool.queue.usage()
    }
    pub fn stage(&self) -> Stage {
        *self.execution.control.stage.lock().unwrap()
    }
    pub fn assert_no_reports(&self) {
        assert_eq!(self.inbox.sender.snapshot().messages, 0);
    }
    pub fn assert_pending(&mut self) {
        assert!(self.jobs.try_next().is_none());
    }
    pub async fn check_thread(&self) {
        let (sent, received) = oneshot::channel();
        self.pool.queue.enqueue(
            self.execution.control.task,
            0,
            Box::new(move |_| {
                sent.send(()).unwrap();
            }),
        );
        received.await.unwrap();
    }
    pub async fn join(mut self) {
        let (key, result) = self.jobs.next().await.unwrap();
        assert_eq!(key, NodeJob::Execute(self.execution.control.task));
        result.unwrap();
        self.execution.control.finished();

        assert!(self.jobs.is_empty());
        self.pool.join();
    }
}
