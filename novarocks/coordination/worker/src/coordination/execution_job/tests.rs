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

//! Writer fixture. The execution crate tests the kernel job with JobProbe.
use super::*;
use crate::{
    DeliveryReporter, TaskControl, TaskDisposal, TaskExecutionMetrics, TaskIngressRetirement,
    TaskInstallation, TaskJobFactory, TaskProposals, TaskProtocolEvent, TaskProtocolObserver,
    TaskUpdateFailure, TaskUpdates, WorkerIngressBacking,
};
use novarocks_execution_types::{
    AcceptedConclusion, NodeExecutionRef, SafeDetail, TaskConclusion, TaskDomainApplication,
    TaskDomainUpdate, TaskFailure, TaskFailurePhase, TaskIdentity, TaskOperationId,
    TerminationDetail, failure::SharedFailureCause,
};
use novarocks_worker_decisions::{
    node_execution::{ExecutionOutcome, TerminalIntent},
    proposal_summary::{Diagnostic, Proposal, SourceId},
};
use std::sync::{
    Condvar, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use tokio::sync::Notify;
#[derive(Default)]
pub(crate) struct Gate {
    released: Mutex<bool>,
    changed: Condvar,
}
impl Gate {
    pub(crate) fn block(&self) {
        drop(
            self.changed
                .wait_while(self.released.lock().unwrap(), |v| !*v)
                .unwrap(),
        )
    }
    pub(crate) fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.changed.notify_all()
    }
}
#[derive(Default)]
pub(crate) struct Host {
    pub(crate) manual_sampling: std::sync::atomic::AtomicBool,
    pub(in crate::coordination) measurements:
        Arc<crate::coordination::statistics::TestMeasurements>,
    pub(crate) capture_filters:
        Mutex<Option<std::sync::mpsc::Sender<crate::TaskDynamicFilterProducer>>>,
    pub(crate) seals: Mutex<Vec<(NodeExecutionRef, crate::RuntimeFilterSealObservation)>>,
    pub(crate) pause_materialization: std::sync::atomic::AtomicBool,
    pub(crate) materializing: Notify,
    pub(crate) materialize: Gate,
    pub(crate) observed_stop: std::sync::atomic::AtomicBool,
    pub(crate) entered: Notify,
    pub(crate) prepare: Gate,
    pub(crate) started: Notify,
    pub(crate) hold_next: std::sync::atomic::AtomicBool,
    pub(crate) before_install: Notify,
    pub(crate) second: Gate,
    pub(crate) refused: std::sync::atomic::AtomicBool,
    pub(crate) apply: Gate,
    pub(crate) applying: Notify,
    pub(crate) withdrawn: AtomicUsize,
    pub(crate) releases: AtomicUsize,
    pub(crate) root: bool,
    pub(crate) on_seal: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    pub(crate) endpoint_seal: Mutex<Option<crate::EndpointSeal>>,
    pub(crate) seal_at_installation: Mutex<Vec<(TaskIdentity, Option<crate::EndpointSeal>)>>,
    pub(crate) finished: Notify,
    pub(crate) retired: Mutex<Option<TaskIngressRetirement>>,
    pub(crate) drops: AtomicUsize,
    pub(crate) assigned: Mutex<Vec<(TaskIdentity, SourceId)>>,
    pub(crate) discarded: Mutex<Vec<(TaskIdentity, SourceId)>>,
    pub(crate) released: Mutex<Vec<SourceId>>,
    pub(crate) on_update: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    pub(crate) fail_update: std::sync::atomic::AtomicBool,
    pub(crate) totals: Mutex<Option<crate::TaskTerminalStatistics>>,
}
impl Host {
    pub(crate) fn finish(&self) {
        self.finished.notify_one();
    }
}
impl WorkerIngressBacking for Host {}
impl TaskExecutionMetrics for Host {
    fn record_task_created(&self) {}
}
impl TaskProtocolObserver for Host {
    fn observe(&self, event: TaskProtocolEvent) {
        if let TaskProtocolEvent::RuntimeFiltersSealed {
            node_execution,
            runtime_filter,
        } = event
        {
            self.seals
                .lock()
                .unwrap()
                .push((node_execution, runtime_filter));
        }
    }
}

pub(crate) fn failure(phase: TaskFailurePhase, source: SourceId) -> Proposal {
    failure_from(phase, source, ExecutionFault("injected failure"))
}

fn failure_from(
    phase: TaskFailurePhase,
    source: SourceId,
    cause: impl FailureProjection + std::fmt::Display,
) -> Proposal {
    let fact = cause.failure_fact();
    let detail = SafeDetail::truncating(&cause.to_string());
    Proposal {
        conclusion: TaskConclusion::Terminated(TerminationDetail::Failed(
            TaskFailure::new_in_phase(fact, detail.clone(), phase),
        )),
        evidence: Some(fact.evidence()),
        source: Some(source),
        cleanup: false,
        diagnostic: Some(Diagnostic {
            fact,
            detail,
            phase,
            cleanup: false,
        }),
    }
}
struct TestControl {
    host: Arc<Host>,
    task: TaskIdentity,
    proposals: TaskProposals,
    accepted: Mutex<Option<AcceptedConclusion>>,
}
impl TaskControl for TestControl {
    fn has_conclusion(&self) -> bool {
        self.accepted.lock().unwrap().is_some()
    }
    fn publish(&self, decision: AcceptedConclusion, _: Option<SourceId>) -> Option<TaskDisposal> {
        self.accepted.lock().unwrap().replace(decision);
        None
    }
    fn discard(&self, id: SourceId) -> TaskDisposal {
        self.host.discarded.lock().unwrap().push((self.task, id));
        Box::new(())
    }
    fn claim_delivery(&self, id: SourceId) {
        self.host.assigned.lock().unwrap().push((self.task, id));
    }
    fn submit(&self, p: Proposal) -> (bool, bool) {
        match self.proposals.propose(p) {
            Ok(id) => (true, id.is_some()),
            Err(_) => (false, true),
        }
    }
    fn job_failed(&self, phase: TaskFailurePhase, _: ExecutionFault) -> Proposal {
        failure(phase, SourceId(1))
    }
    fn owner_failed(&self, phase: TaskFailurePhase) -> Proposal {
        failure(phase, SourceId(2))
    }
    fn process_memory_limit(
        &self,
        cause: novarocks_memory_failure::ProcessMemoryLimitFailure,
        phase: TaskFailurePhase,
    ) -> (bool, bool) {
        self.submit(failure_from(phase, SourceId(3), cause))
    }
    #[cfg(novarocks_dev_controls)]
    fn fault_probe(self: Arc<Self>) -> Option<Arc<dyn crate::TaskFaultProbe>> {
        None
    }
}
impl TaskJobFactory for Arc<Host> {
    fn for_node(&self, reporter: DeliveryReporter) -> Arc<dyn NodeTaskJobs> {
        Arc::new(FixtureJobs {
            host: self.clone(),
            reporter,
        })
    }
}
struct FixtureJobs {
    host: Arc<Host>,
    reporter: DeliveryReporter,
}
impl NodeTaskJobs for FixtureJobs {
    fn job(&self, request: TaskJobRequest) -> TaskJob {
        let host = self.host.clone();
        let (tx, rx) = oneshot::channel();
        let (statistics, finalizer) = request.statistics.bind(host.measurements.clone());
        if let Some(send) = host.capture_filters.lock().unwrap().take() {
            send.send(request.dynamic_filters).unwrap();
        }
        let sampler = statistics.clone();
        let task = request.descriptor.identity();
        let control = Arc::new(TestControl {
            host: host.clone(),
            task,
            proposals: request.reports.proposals(),
            accepted: Mutex::default(),
        });
        let ingress = request.ingress;
        let prepare = Box::new(move |dispatch| {
            let _ingress = ingress;
            let PreparationDispatch::Run(_charge) = dispatch else {
                return;
            };
            if host.hold_next.swap(false, Ordering::SeqCst) {
                host.before_install.notify_one();
                host.second.block();
                host.refused.store(true, Ordering::SeqCst);
                return;
            }
            host.entered.notify_one();
            host.prepare.block();
            let _ = tx.send(());
        });
        let host = self.host.clone();
        let run = Box::pin(async move {
            if rx.await.is_err() {
                return;
            }

            if !host.manual_sampling.load(Ordering::SeqCst) {
                sampler.bind_split_sampler(|| {
                    vec![novarocks_execution_types::SplitProgress {
                        plan_node_id: novarocks_execution_types::PlanNodeId::new(3).unwrap(),
                        received_through: None,
                        dequeued_through: None,
                        queued_items: 0,
                        queued_bytes: 0,
                        window_bytes: 128,
                        closed: false,
                    }]
                    .into()
                });
            }
            let data = host.clone();
            let installation = TaskInstallation {
                withdrawable_edges: [
                    novarocks_execution_types::ExchangeEdgeId::from_physical_ordinal(1).unwrap(),
                ]
                .into(),
                install: Box::new(move || {
                    let seal = *data.endpoint_seal.lock().unwrap();
                    data.seal_at_installation.lock().unwrap().push((task, seal));
                    Ok(None)
                }),
            };
            request.reports.installed(host.clone(), installation);
            request.reports.ready();
            let stop = request.signals.stop();
            let started =
                tokio::select! {biased; _=stop.stopped()=>false, p=request.permission=>p.is_ok()};
            if started {
                host.started.notify_one();
                tokio::select! {_=stop.stopped()=>{},_=host.finished.notified()=>{}}
            }
            request.signals.begin_cleanup();
            request.reports.drivers_stopped();
            let _ = request.stopped.await;
            let (_, _, _, counters) = finalizer.seal_execution(crate::TaskTerminalStatistics {
                statistics: Vec::new(),
                truncated: false,
            });
            request.reports.outcome(ExecutionOutcome {
                counters: Some(counters),
                intent: if host.root && started {
                    TerminalIntent::SuccessfulProduction {
                        completed_output: novarocks_execution_types::TaskOutputFacts::new(true),
                    }
                } else {
                    TerminalIntent::FinishExistingTermination { output: None }
                },
                final_memory: None,
                final_split_progress: Default::default(),
                final_statistics: host.totals.lock().unwrap().take(),
            });
            *host.retired.lock().unwrap() = Some(
                request
                    .retirement
                    .await
                    .unwrap_or(TaskIngressRetirement::FailureStop),
            );
            host.drops.fetch_add(1, Ordering::SeqCst);
        });
        TaskJob {
            statistics,
            control,
            run,
            prepare,
        }
    }
    fn delivery_failed(&self, _: SharedFailureCause) {
        self.reporter
            .report(failure(TaskFailurePhase::Execution, SourceId(27)));
    }
    fn finish_delivery(&self, id: SourceId) -> TaskDisposal {
        self.host.released.lock().unwrap().push(id);
        Box::new(())
    }
    fn abandon_deliveries(&self) -> TaskDisposal {
        Box::new(())
    }
}

impl TaskUpdates for Host {
    fn apply(
        &self,
        domain: &TaskDomainUpdate,
        _: TaskOperationId,
    ) -> Result<TaskDomainApplication, Box<TaskUpdateFailure>> {
        if self.fail_update.load(Ordering::Acquire) {
            if let Some(callback) = self.on_update.lock().unwrap().take() {
                callback();
            }
            self.applying.notify_one();
            self.apply.block();
            let proposal = failure(TaskFailurePhase::Execution, SourceId(12));
            let diagnostic = proposal.diagnostic.as_ref().unwrap();
            return Err(Box::new(TaskUpdateFailure{
                refusal:novarocks_worker_decisions::node_execution::TaskUpdateRefusal::Domain(Box::new(novarocks_worker_decisions::node_execution::DomainRefusal{
                    outcome:novarocks_execution_types::operation::DomainFailureOutcome::InvalidStateOrRequest,
                    failure:novarocks_execution_types::operation::OperationDomainFailure::new(diagnostic.fact,diagnostic.detail.clone())})),
                proposal
            }));
        }
        match domain {
            TaskDomainUpdate::CloseExchangeDestination { .. } => {
                self.withdrawn.fetch_add(1, Ordering::SeqCst);
                Ok(TaskDomainApplication::Applied)
            }
            TaskDomainUpdate::SplitAssignment(input) => {
                self.applying.notify_one();
                self.apply.block();
                Ok(TaskDomainApplication::Split {
                    watermark: novarocks_execution_types::SplitWatermark::empty()
                        .apply_offer(input.offer()),
                    no_demand: true,
                })
            }
            _ => unreachable!(),
        }
    }
}

#[tokio::test]
async fn closed_job_scope_returns_ingress_without_queueing_or_leaving_live_work() {
    use crate::coordination::writer::tests::task;
    use novarocks_execution_types::{ExchangeTopology, FrozenBytes};
    struct Backing;
    impl WorkerIngressBacking for Backing {}
    let host = Arc::new(Host::default());
    let ports = Arc::new(TaskExecutionPorts::new(
        crate::local_activity::TestTermination(std::time::Duration::from_secs(1)),
        host.clone(),
        host.clone(),
    ));
    let activity = ports.local_activity();
    activity.bind_node(|| crate::MonotonicInstant::ORIGIN, || {});
    let service = ExecutionService {
        queue: Arc::default(),
        ports,
        executor: JobExecutor::data(tokio::runtime::Handle::current()),
        handoff: Arc::new(|_| panic!("no step was registered")),
    };
    let mut jobs = JobScope::new(|_| panic!("no job was registered"));
    jobs.close(tokio::time::Instant::now());
    let sender = Arc::new(Sender::default());
    let node = host.for_node(DeliveryReporter::new(&sender));
    let backing = Arc::new(Backing);
    let observed = Arc::downgrade(&backing);
    let task = task(1);
    let result = service.accept(
        &sender,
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
                std::num::NonZeroUsize::MIN,
                ExchangeTopology::default(),
            )),
            input: TaskCreationInput::new(FrozenBytes::freeze_encoded(vec![1])),
            ingress: WorkerIngressResponsibility::from_admitted(backing),
        },
    );
    assert!(result.is_err());
    assert!(jobs.is_empty());
    assert!(observed.upgrade().is_none());
    assert!(!activity.has_active_local_work());
    assert_eq!(service.queue.usage().waiting, 0);
}

impl crate::NodeDataControl for Host {
    fn seal_endpoints(&self, seal: crate::EndpointSeal) {
        let mut state = self.endpoint_seal.lock().unwrap();
        *state = (*state).max(Some(seal));
        drop(state);
        if let Some(callback) = self.on_seal.lock().unwrap().take() {
            callback()
        }
    }
    fn retains_normal_close(&self) -> bool {
        false
    }
    fn seal_roots(
        &self,
        _: novarocks_execution_types::root_lifetime::RootRetentionClose,
    ) -> Vec<crate::RootSeal> {
        vec![]
    }
    fn retire_roots(&self) {}
    fn root_snapshot(
        &self,
        _: &mut dyn FnMut(TaskIdentity) -> Option<bool>,
    ) -> Option<crate::RootOwnershipSnapshot> {
        Some(Default::default())
    }
    fn exchange_snapshot(&self) -> Option<crate::ExchangeRetentionSnapshot> {
        Some(Default::default())
    }
}
impl Host {
    pub(crate) fn services(self: &Arc<Self>) -> crate::NodeServices<Self> {
        crate::NodeServices {
            data: self.clone(),
            shared: self.clone(),
            jobs: Arc::new(self.clone()),
        }
    }
}
