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

//! One accepted Task, one job and one preparation entry. Only the writer
//! issues permission to start, acknowledges driver stop and directs retirement.
use super::{
    execution_job::TaskSignals,
    message::{NodeMessage, Sender},
    shared::JobHandoff,
};
use crate::{
    QueuedPreparation, TaskIngressRetirement, TaskInstallation, TaskScanSourceIssuer,
    WorkerIngressResponsibility,
};
use novarocks_coordination_runtime::JobExecutor;
use novarocks_execution_types::{
    AcceptedConclusion, TaskCreationInput, TaskDescriptor, TaskDomainApplication, TaskDomainUpdate,
    TaskFailurePhase, TaskIdentity, TaskOperationId, failure::SharedFailureCause,
};
use novarocks_worker_decisions::{
    node_execution::TaskUpdateRefusal,
    proposal_summary::{Proposal, ProposalSummary, SourceId},
};
use std::{
    pin::Pin,
    sync::{Arc, Weak},
};
use tokio::sync::oneshot;

pub use super::{
    dynamic_filters::{TaskDynamicFilterProducer, TaskDynamicFilterWriter},
    statistics::{
        TaskInfoSource, TaskMeasurements, TaskMemorySampler, TaskStatisticsFinalizer,
        TaskStatisticsProducer, TaskStatisticsRegistration,
    },
};
pub use novarocks_worker_decisions::node_execution::ExecutionOutcome;

pub struct TaskUpdateFailure {
    pub refusal: TaskUpdateRefusal,
    pub proposal: Proposal,
}

pub trait TaskUpdates: Send + Sync {
    fn apply(
        &self,
        domain: &TaskDomainUpdate,
        operation: TaskOperationId,
    ) -> Result<TaskDomainApplication, Box<TaskUpdateFailure>>;
}

/// Dropped by the existing cleanup job, outside the writer and its locks.
pub type TaskDisposal = Box<dyn Send>;

/// Development actions on the original Task. Only execution can compare
/// the injected cause with its accepted receipt.
#[cfg(novarocks_dev_controls)]
pub trait TaskFaultProbe: Send + Sync {
    fn is_stopped(&self) -> bool;
    fn inject(self: Arc<Self>) -> Pin<Box<dyn Future<Output = bool> + Send>>;
    fn evidence_failed(&self, detail: novarocks_execution_types::failure::BoundedDetail);
}

pub trait TaskControl: Send + Sync {
    fn has_conclusion(&self) -> bool;
    fn publish(
        &self,
        decision: AcceptedConclusion,
        source: Option<SourceId>,
    ) -> Option<TaskDisposal>;
    fn discard(&self, source: SourceId) -> TaskDisposal;
    fn claim_delivery(&self, source: SourceId);
    fn submit(&self, proposal: Proposal) -> (bool, bool);
    fn job_failed(&self, phase: TaskFailurePhase, fault: crate::ExecutionFault) -> Proposal;
    fn owner_failed(&self, phase: TaskFailurePhase) -> Proposal;
    fn process_memory_limit(
        &self,
        cause: novarocks_memory_failure::ProcessMemoryLimitFailure,
        phase: TaskFailurePhase,
    ) -> (bool, bool);
    #[cfg(novarocks_dev_controls)]
    fn fault_probe(self: Arc<Self>) -> Option<Arc<dyn TaskFaultProbe>>;
}

pub struct TaskJob {
    pub statistics: TaskStatisticsProducer,
    pub control: Arc<dyn TaskControl>,
    pub run: Pin<Box<dyn Future<Output = ()> + Send>>,
    pub prepare: QueuedPreparation,
}

pub trait TaskJobFactory: Send + Sync {
    fn for_node(&self, reporter: DeliveryReporter) -> Arc<dyn NodeTaskJobs>;
}

/// This instance and its source allocation belong to one node incarnation.
pub trait NodeTaskJobs: Send + Sync {
    fn job(&self, request: TaskJobRequest) -> TaskJob;
    fn delivery_failed(&self, cause: SharedFailureCause);
    fn finish_delivery(&self, source: SourceId) -> TaskDisposal;
    fn abandon_deliveries(&self) -> TaskDisposal;
}

#[derive(Clone)]
pub struct DeliveryReporter(Weak<Sender>);
impl DeliveryReporter {
    pub(super) fn new(sender: &Arc<Sender>) -> Self {
        Self(Arc::downgrade(sender))
    }

    pub fn report(&self, failure: Proposal) -> bool {
        self.0.upgrade().is_some_and(|sender| {
            sender
                .send(NodeMessage::DeliveryFailed {
                    failure: Box::new(failure),
                })
                .is_ok()
        })
    }
}

pub struct TaskJobRequest {
    pub input: TaskCreationInput,
    pub descriptor: Arc<TaskDescriptor>,
    pub ingress: WorkerIngressResponsibility,
    pub scan_sources: TaskScanSourceIssuer,
    pub signals: Arc<TaskSignals>,
    pub reports: TaskReports,
    pub executor: JobExecutor,
    pub handoff: JobHandoff,
    pub permission: oneshot::Receiver<()>,
    pub stopped: oneshot::Receiver<()>,
    pub retirement: oneshot::Receiver<TaskIngressRetirement>,
    pub statistics: TaskStatisticsRegistration,
    pub dynamic_filters: TaskDynamicFilterProducer,
    #[cfg(novarocks_dev_controls)]
    pub read: crate::TaskStatusRead,
}

/// Retain the original inbox only for the lifetime of the job.
pub struct TaskReports {
    pub(super) sender: Arc<Sender>,
    pub(super) task: TaskIdentity,
}
impl TaskReports {
    pub fn proposals(&self) -> TaskProposals {
        TaskProposals {
            sender: Arc::downgrade(&self.sender),
            task: self.task,
        }
    }
    pub fn installed(
        &self,
        endpoints: Arc<dyn TaskUpdates>,
        installation: TaskInstallation,
    ) -> bool {
        self.sender
            .send(NodeMessage::Installed {
                task: self.task,
                endpoints,
                installation: Box::new(installation),
            })
            .is_ok()
    }
    pub fn ready(&self) -> bool {
        self.sender
            .send(NodeMessage::ReadyToRun { task: self.task })
            .is_ok()
    }
    pub fn drivers_stopped(&self) -> bool {
        self.sender
            .send(NodeMessage::DriversStopped { task: self.task })
            .is_ok()
    }
    pub fn outcome(&self, outcome: ExecutionOutcome) -> bool {
        self.sender
            .send(NodeMessage::ExecutionOutcome {
                task: self.task,
                outcome: Box::new(outcome),
            })
            .is_ok()
    }
}

pub struct TaskProposals {
    sender: Weak<Sender>,
    task: TaskIdentity,
}
impl TaskProposals {
    pub fn propose(&self, proposal: Proposal) -> Result<Option<SourceId>, Proposal> {
        match self.sender.upgrade() {
            None => Err(proposal),
            Some(sender) => sender.propose(self.task, proposal),
        }
    }
    pub fn cleanup(&self, batch: Box<ProposalSummary>) {
        if let Some(sender) = self.sender.upgrade() {
            let _ = sender.send(NodeMessage::Proposals {
                task: self.task,
                batch,
            });
        }
    }
}

#[cfg(novarocks_dev_controls)]
pub fn preparation_for_test(
    task: TaskIdentity,
) -> (
    crate::TaskStatusRead,
    TaskStatisticsProducer,
    TaskStatisticsFinalizer,
    TaskDynamicFilterProducer,
) {
    let sender = Arc::new(super::message::Sender::default());
    let (statistics, final_statistics) = TaskStatisticsProducer::new(
        task,
        sender.clone(),
        Arc::new(super::statistics::IdleMeasurements),
    );
    let (dynamic_filters, _) = TaskDynamicFilterProducer::new(task, sender);
    (
        crate::TaskStatusRead(Arc::new(super::publication::TaskReadBinding::new(task))),
        statistics,
        final_statistics,
        dynamic_filters,
    )
}
