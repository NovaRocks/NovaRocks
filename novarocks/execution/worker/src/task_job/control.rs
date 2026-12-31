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
use super::{ExecutionFault, Sources, Stage};
use crate::task_conclusion::PreparedTaskConclusion;
use novarocks_execution::runtime::task_control::{
    AcceptedTaskConclusion, TaskConclusionPort, TaskConclusionProposal,
};
use novarocks_execution::runtime::{
    observable::Observable,
    task::ExecutionFailure,
    task_control::TaskExecutionPort,
    task_measurements::{TaskCpuTimers, TaskExecutionMeasurements},
};
use novarocks_execution_types::{
    AcceptedConclusion, TaskConclusion, TaskFailurePhase, TaskIdentity, TerminationDetail,
    failure::{FailureEvidence, FailureProjection},
};
use novarocks_worker::{TaskControl, TaskDisposal, TaskProposals, TaskSignals};
use novarocks_worker_decisions::proposal_summary::{
    Diagnostic, Proposal, ProposalSummary, SourceId,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

type Receipt = Arc<AcceptedTaskConclusion<ExecutionFailure>>;

pub(super) struct Measurements(TaskExecutionMeasurements);
impl Measurements {
    pub(super) fn new(timers: TaskCpuTimers) -> Self {
        Self(TaskExecutionMeasurements::new(timers))
    }
    pub(super) fn diagnostics(&self) -> novarocks_execution_types::TaskDiagnostics {
        self.0.diagnostics()
    }
    /// The last reading, taken once no driver can move the times any more.
    pub(super) fn final_diagnostics(&self) -> novarocks_execution_types::TaskDiagnostics {
        self.0.settle_timeline();
        self.0.diagnostics()
    }
}
impl novarocks_worker::TaskInfoSource for Measurements {
    fn details(
        &self,
    ) -> (
        Vec<novarocks_execution_types::OperatorStats>,
        Vec<novarocks_execution_types::DriverStats>,
    ) {
        self.0.details()
    }
}
impl novarocks_worker::TaskMeasurements for Measurements {
    fn observes_memory(&self) -> bool {
        self.0.observes_memory()
    }
    fn sample_memory(&self) -> Option<novarocks_execution_types::TaskResourceFacts> {
        self.0.sample_memory()
    }
    fn snapshot(&self) -> novarocks_execution_types::TaskExecutionCounters {
        self.0.snapshot()
    }
}

pub(crate) struct Control {
    pub task: TaskIdentity,
    pub(super) signals: Arc<TaskSignals>,
    measurements: Arc<Measurements>,
    sender: TaskProposals,
    node: Arc<Sources>,
    accepted: Mutex<Option<Receipt>>,
    sources: Mutex<BTreeMap<SourceId, ExecutionFailure>>,
    observable: Arc<Observable>,
}

impl Control {
    pub(super) fn new(
        task: TaskIdentity,
        signals: Arc<TaskSignals>,
        sender: TaskProposals,
        node: Arc<Sources>,
        measurements: Arc<Measurements>,
    ) -> Arc<Self> {
        Arc::new(Self {
            task,
            signals,
            sender,
            node,
            measurements,
            accepted: Mutex::default(),
            sources: Mutex::default(),
            observable: Arc::new(Observable::new()),
        })
    }
    pub fn enter(&self, stage: Stage) {
        self.signals.enter(stage)
    }
    pub fn signal(&self) {
        self.signals.signal()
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
            let source = self.node.allocate();
            self.retain(source, cause);
            proposal.source = Some(source);
        }
        proposal
    }
    pub fn propose(&self, proposal: TaskConclusionProposal<ExecutionFailure>) -> (bool, bool) {
        self.send(self.prepare(proposal))
    }
    fn send(&self, proposal: Proposal) -> (bool, bool) {
        let (sent, released) = match self.sender.propose(proposal) {
            Ok(released) => (true, released),
            Err(proposal) => (false, proposal.source),
        };
        if let Some(source) = released {
            drop(self.take(source))
        }
        (sent, released.is_some())
    }
    fn publish(&self, neutral: AcceptedConclusion, source: Option<SourceId>) -> Option<Receipt> {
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
    pub fn cause(&self) -> Option<TerminationDetail> {
        match self.accepted()?.neutral().conclusion() {
            TaskConclusion::Terminated(cause) => Some(cause.clone()),
            TaskConclusion::Succeeded => None,
        }
    }
    pub fn fail(&self, phase: TaskFailurePhase, fault: ExecutionFault) {
        TaskConclusionPort::submit(
            self,
            TaskConclusionProposal::Failed {
                cause: ExecutionFailure::from_domain(fault),
                phase,
            },
        );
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
    fn execution_measurements(&self) -> Option<&TaskExecutionMeasurements> {
        Some(&self.measurements.0)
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
        self.sender.cleanup(batch);
    }
    fn is_stopped(&self) -> bool {
        self.signals.is_stopped()
    }
    fn stop_observable(&self) -> Arc<Observable> {
        self.observable.clone()
    }
    fn wait_until_stopped(&self, duration: Duration) -> bool {
        self.signals.wait_until_stopped(duration)
    }
}

impl TaskControl for Control {
    fn has_conclusion(&self) -> bool {
        self.accepted().is_some()
    }
    fn publish(
        &self,
        decision: AcceptedConclusion,
        source: Option<SourceId>,
    ) -> Option<TaskDisposal> {
        self.publish(decision, source)
            .map(|r| Box::new(r) as TaskDisposal)
    }
    fn discard(&self, source: SourceId) -> TaskDisposal {
        Box::new(self.take(source))
    }
    fn claim_delivery(&self, source: SourceId) {
        self.retain(source, self.node.delivery(source))
    }
    fn submit(&self, proposal: Proposal) -> (bool, bool) {
        self.send(proposal)
    }
    fn job_failed(&self, phase: TaskFailurePhase, fault: ExecutionFault) -> Proposal {
        self.prepare(TaskConclusionProposal::Failed {
            phase,
            cause: ExecutionFailure::from_domain(fault),
        })
    }
    fn owner_failed(&self, phase: TaskFailurePhase) -> Proposal {
        self.prepare(TaskConclusionProposal::Failed {
            phase,
            cause: ExecutionFailure::from_domain(novarocks_worker::ProtocolOwnerFailed),
        })
    }
    fn process_memory_limit(
        &self,
        cause: novarocks_memory_failure::ProcessMemoryLimitFailure,
        phase: TaskFailurePhase,
    ) -> (bool, bool) {
        self.propose(TaskConclusionProposal::Failed {
            cause: ExecutionFailure::from_domain(cause),
            phase,
        })
    }
    #[cfg(novarocks_dev_controls)]
    fn fault_probe(self: Arc<Self>) -> Option<Arc<dyn novarocks_worker::TaskFaultProbe>> {
        Some(self)
    }
}

#[cfg(novarocks_dev_controls)]
impl novarocks_worker::TaskFaultProbe for Control {
    fn is_stopped(&self) -> bool {
        self.signals.is_stopped()
    }

    fn inject(self: Arc<Self>) -> std::pin::Pin<Box<dyn Future<Output = bool> + Send>> {
        let ready = Arc::new(tokio::sync::Notify::new());
        let notice = ready.clone();
        let subscription = self
            .observable
            .subscribe(Arc::new(move || notice.notify_one()));
        let original = crate::execution_fault::injected_task_execution_failure();
        self.propose(TaskConclusionProposal::Failed {
            cause: original.clone(),
            phase: TaskFailurePhase::Execution,
        });
        Box::pin(async move {
            let _subscription = subscription;
            loop {
                let changed = ready.notified();
                if let Some(accepted) = self.accepted() {
                    return accepted
                        .originating_failure()
                        .is_some_and(|cause| std::ptr::eq(cause.cause(), original.cause()));
                }
                changed.await;
            }
        })
    }

    fn evidence_failed(&self, detail: novarocks_execution_types::failure::BoundedDetail) {
        self.report_cleanup(
            &crate::execution_fault::evidence_failure(detail),
            TaskFailurePhase::Execution,
        );
    }
}
