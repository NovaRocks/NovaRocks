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

//! The execution kernel proposes conclusions. Only the writer publishes one.
use super::super::{
    message::{NodeMessage, Sender},
    preparation::Queue,
};
use super::{ExecutionFault, Stage};
use crate::{WorkerLocalWork, task_conclusion::PreparedTaskConclusion};
use novarocks_execution::runtime::{
    execution_health::{
        ExecutionExitFault, ExecutionExitNotice, ExecutionExitOrigin, ExecutionExitRegistration,
        ExecutionHealth,
    },
    observable::Observable,
    task::ExecutionFailure,
    task_control::TaskExecutionPort,
    task_measurements::TaskExecutionMeasurements,
};
use novarocks_execution_types::{
    AcceptedConclusion, AcceptedTaskConclusion, TaskConclusion, TaskConclusionPort,
    TaskConclusionProposal, TaskFailurePhase, TaskIdentity, TerminationDetail,
    failure::{FailureEvidence, FailureFact, FailureProjection},
};
use novarocks_resource_api::stop::StopSource;
use novarocks_worker_decisions::proposal_summary::{
    Diagnostic, Proposal, ProposalSummary, SourceId,
};
use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    sync::{
        Arc, Condvar, Mutex, OnceLock, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify;

type Receipt = Arc<AcceptedTaskConclusion<ExecutionFailure>>;

pub(crate) struct Control {
    pub task: TaskIdentity,
    pub local: WorkerLocalWork,
    pub stop: StopSource,
    pub measurements: Arc<TaskExecutionMeasurements>,
    pub stage: Mutex<Stage>,
    sender: Weak<Sender>,
    queue: Arc<Queue>,
    accepted: Mutex<Option<Receipt>>,
    sources: Mutex<BTreeMap<SourceId, ExecutionFailure>>,
    ids: Arc<AtomicU64>,
    observable: Arc<Observable>,
    changed: Condvar,
    wait: Mutex<bool>,
    health: Arc<ExecutionHealth>,
    registration: OnceLock<ExecutionExitRegistration>,
    fault: OnceLock<ExecutionExitFault>,
    unresolved: Notify,
}

impl Control {
    pub fn new(
        task: TaskIdentity,
        local: WorkerLocalWork,
        health: Arc<ExecutionHealth>,
        sender: &Arc<Sender>,
        queue: Arc<Queue>,
        ids: Arc<AtomicU64>,
    ) -> Arc<Self> {
        let result = Arc::new(Self {
            task,
            local,
            health,
            queue,
            ids,
            sender: Arc::downgrade(sender),
            stage: Mutex::new(Stage::Queued),
            stop: StopSource::new(),
            measurements: Arc::default(),
            accepted: Mutex::default(),
            sources: Mutex::default(),
            observable: Arc::new(Observable::new()),
            wait: Mutex::new(false),
            changed: Condvar::new(),
            fault: OnceLock::new(),
            unresolved: Notify::new(),
            registration: OnceLock::new(),
        });
        let notice: Arc<dyn ExecutionExitNotice> = result.clone();
        let registration = result
            .health
            .register_task(task, Arc::downgrade(&notice))
            .expect("unique Task execution");
        assert!(result.registration.set(registration).is_ok());
        result
    }
    pub fn enter(&self, stage: Stage) {
        *self.stage.lock().expect("task stage") = stage;
        tracing::trace!(task=%self.task, ?stage, "Task execution job entered stage");
    }
    pub fn retain(&self, source: SourceId, failure: ExecutionFailure) {
        self.sources
            .lock()
            .expect("task causes")
            .insert(source, failure);
    }
    pub fn take(&self, source: SourceId) -> ExecutionFailure {
        self.sources
            .lock()
            .expect("task causes")
            .remove(&source)
            .expect("retained failure")
    }
    pub fn prepare(&self, proposal: TaskConclusionProposal<ExecutionFailure>) -> Proposal {
        let (mut proposal, cause) = PreparedTaskConclusion::new(proposal).into_protocol();
        if let Some(cause) = cause {
            let source = SourceId(self.ids.fetch_add(1, Ordering::Relaxed));
            self.retain(source, cause);
            proposal.source = Some(source);
        }
        proposal
    }
    pub fn propose(&self, proposal: TaskConclusionProposal<ExecutionFailure>) -> (bool, bool) {
        self.send(self.prepare(proposal))
    }
    fn send(&self, proposal: Proposal) -> (bool, bool) {
        let Some(sender) = self.sender.upgrade() else {
            if let Some(source) = proposal.source {
                drop(self.take(source))
            }
            return (false, true);
        };
        let (sent, released) = match sender.propose(self.task, proposal) {
            Ok(released) => (true, released),
            Err(proposal) => (false, proposal.source),
        };
        if let Some(source) = released {
            drop(self.take(source))
        }
        (sent, released.is_some())
    }
    pub fn publish(
        &self,
        generation: u64,
        conclusion: TaskConclusion,
        source: Option<SourceId>,
    ) -> Option<Receipt> {
        let neutral = AcceptedConclusion::new(
            self.task,
            NonZeroU64::new(generation).expect("conclusion generation"),
            conclusion,
        );
        let cause = source.map(|id| {
            self.sources
                .lock()
                .expect("task causes")
                .get(&id)
                .expect("accepted source")
                .clone()
        });
        let receipt = AcceptedTaskConclusion::new(neutral, cause)
            .expect("original failure matches published conclusion");
        self.accepted
            .lock()
            .expect("task receipt")
            .replace(Arc::new(receipt))
    }
    pub fn signal(&self) {
        self.local.begin_cleanup();
        self.stop.request_stop();
        self.queue.withdraw(self.task);
        let _wait = self.wait.lock().expect("task wait");
        self.changed.notify_all();
    }
    pub fn finished(&self) {
        *self.wait.lock().expect("task wait") = true;
        self.changed.notify_all();
        self.local.exited();
    }
    pub fn cause(&self) -> Option<TerminationDetail> {
        match self.accepted()?.neutral().conclusion() {
            TaskConclusion::Terminated(cause) => Some(cause.clone()),
            TaskConclusion::Succeeded => None,
        }
    }
    pub async fn fault(&self) -> ExecutionExitFault {
        self.unresolved.notified().await;
        *self.fault.get().expect("notified exit fault")
    }
    pub fn fail(&self, phase: TaskFailurePhase, fault: ExecutionFault) {
        self.submit(TaskConclusionProposal::Failed {
            cause: ExecutionFailure::from_domain(fault),
            phase,
        });
    }
}
impl ExecutionExitNotice for Control {
    fn unresolved(&self, fault: ExecutionExitFault) {
        if self.fault.set(fault).is_ok() {
            self.unresolved.notify_one()
        }
    }
}
impl TaskConclusionPort<ExecutionFailure> for Control {
    fn identity(&self) -> TaskIdentity {
        self.task
    }
    fn accepted(&self) -> Option<Receipt> {
        self.accepted.lock().expect("task receipt").clone()
    }
    fn submit(&self, proposal: TaskConclusionProposal<ExecutionFailure>) {
        self.propose(proposal);
    }
}
impl TaskExecutionPort for Control {
    fn execution_health(&self) -> Arc<ExecutionHealth> {
        self.health.clone()
    }
    fn execution_measurements(&self) -> Option<&TaskExecutionMeasurements> {
        Some(&self.measurements)
    }
    fn report_cleanup(&self, cause: &ExecutionFailure, phase: TaskFailurePhase) {
        let fact = cause.failure_fact();
        if fact.evidence() != FailureEvidence::StopObservation {
            let mut proposal = self.prepare(TaskConclusionProposal::Failed {
                cause: cause.clone(),
                phase,
            });
            proposal.cleanup = true;
            if let Some(diagnostic) = proposal.diagnostic.as_mut() {
                diagnostic.cleanup = true;
            }
            self.send(proposal);
            return;
        }
        // Cleanup observed this Task's own stop. It proposes no conclusion.
        let mut batch = Box::<ProposalSummary>::default();
        batch.cleanup(Diagnostic {
            fact,
            phase,
            cleanup: true,
            detail: cause.safe_detail_for_fact(fact),
        });
        if let Some(sender) = self.sender.upgrade() {
            let _ = sender.send(NodeMessage::Proposals {
                task: self.task,
                batch,
            });
        }
    }
    fn report_unresolved_exit(&self, fact: FailureFact, phase: TaskFailurePhase) {
        self.health.report_unresolved(
            ExecutionExitOrigin::Task {
                identity: self.task,
                phase,
            },
            fact,
        );
    }
    fn report_unresolved_failure(&self, cause: &ExecutionFailure, phase: TaskFailurePhase) {
        self.submit(TaskConclusionProposal::Failed {
            cause: cause.clone(),
            phase,
        });
        self.report_unresolved_exit(cause.failure_fact(), phase);
    }
    fn is_stopped(&self) -> bool {
        self.stop.is_stopped()
    }
    fn stop_observable(&self) -> Arc<Observable> {
        self.observable.clone()
    }
    fn wait_until_stopped(&self, duration: Duration) -> bool {
        let wait = self.wait.lock().expect("task wait");
        let (exited, _) = self
            .changed
            .wait_timeout_while(wait, duration, |exited| !*exited && !self.is_stopped())
            .expect("task wait");
        *exited || self.is_stopped()
    }
}
