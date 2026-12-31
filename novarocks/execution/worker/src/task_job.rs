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

//! One job owns a prepared Task until its receiver has actually retired.
mod control;
mod ports;
use self::control::Control;
use crate::{TaskPreparationView, task_conclusion::PreparedTaskConclusion};
use novarocks_coordination_runtime::{JobExecutor, JobScope};
use novarocks_execution::runtime::task_control::{TaskConclusionPort, TaskConclusionProposal};
use novarocks_execution::runtime::{
    task::ExecutionFailure,
    task_control::{TaskExecutionControl, TaskExecutionPort},
};
use novarocks_execution_types::{
    TaskDomainApplication, TaskDomainUpdate, TaskFailure, TaskFailurePhase, TaskIdentity,
    TaskOperationId, TerminationDetail,
    failure::{FailureProjection, SharedFailureCause},
};
use novarocks_worker::{
    DeliveryReporter, ExecutionFault, METRIC_PUBLISH_MIN_INTERVAL, NodeTaskJobs, PendingRollback,
    PreparationDispatch, TaskDisposal, TaskIngressRetirement, TaskJob, TaskJobFactory,
    TaskJobRequest, TaskJobStage as Stage, TaskReports, TaskStatisticsProducer, TaskUpdateFailure,
};
use novarocks_worker_decisions::node_execution::TerminalIntent;
use novarocks_worker_decisions::{
    node_execution::{DomainRefusal, TaskUpdateRefusal},
    proposal_summary::SourceId,
};
pub use ports::*;
use std::{
    collections::BTreeMap,
    sync::{Mutex, atomic::Ordering},
};
use std::{
    sync::{Arc, atomic::AtomicU64},
    task::{Context, Poll, Wake, Waker},
};
use tokio::sync::{Notify, oneshot};

/// The one wake target of everything this Task waits for while it leaves. It
/// exists before the preparation and keeps a wake that arrives during a poll.
#[derive(Default)]
struct ExitWake(Notify);
impl Wake for ExitWake {
    fn wake(self: Arc<Self>) {
        self.0.notify_one();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.notify_one();
    }
}

type Compile = Box<dyn FnOnce() -> Result<Arc<dyn PreparedTask>, PreparationFailure> + Send>;
enum Preparation {
    Ready(Arc<dyn PreparedTask>),
    Failed(Box<PreparationFailure>),
    Withdrawn(Compile),
    Closed(Compile),
}
/// The bytes return after the rolled-back resources are gone.
struct HeldRollback {
    rollback: Box<dyn PreparationRollback>,
    _held: PendingRollback,
}
impl PreparationRollback for HeldRollback {
    fn poll_rollback(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        self.rollback.poll_rollback(cx)
    }
}

/// All Task proposals and RF deliveries in a node share this sequence.
/// An event lives here until the writer has assigned every selected reference.
#[derive(Default)]
struct Sources {
    ids: AtomicU64,
    pending: Mutex<BTreeMap<SourceId, ExecutionFailure>>,
}
impl Sources {
    fn allocate(&self) -> SourceId {
        SourceId(self.ids.fetch_add(1, Ordering::Relaxed))
    }
    fn delivery(&self, source: SourceId) -> ExecutionFailure {
        self.pending
            .lock()
            .expect("delivery causes")
            .get(&source)
            .expect("original delivery")
            .clone()
    }
}

pub struct WorkerTaskJobs(Arc<dyn TaskPreparer>, Arc<crate::NodeData>);
impl WorkerTaskJobs {
    pub fn new(preparer: Arc<dyn TaskPreparer>, data: Arc<crate::NodeData>) -> Self {
        Self(preparer, data)
    }
}
impl TaskJobFactory for WorkerTaskJobs {
    fn for_node(&self, reporter: DeliveryReporter) -> Arc<dyn NodeTaskJobs> {
        Arc::new(NodeJobs {
            preparer: self.0.clone(),
            data: self.1.clone(),
            sources: Arc::default(),
            reporter,
        })
    }
}
struct NodeJobs {
    data: Arc<crate::NodeData>,
    preparer: Arc<dyn TaskPreparer>,
    sources: Arc<Sources>,
    reporter: DeliveryReporter,
}
impl NodeTaskJobs for NodeJobs {
    fn delivery_failed(&self, cause: SharedFailureCause) {
        let (mut failure, original) = PreparedTaskConclusion::new(TaskConclusionProposal::Failed {
            phase: TaskFailurePhase::Execution,
            cause: ExecutionFailure::from_domain(cause),
        })
        .into_protocol();
        let source = self.sources.allocate();
        self.sources
            .pending
            .lock()
            .expect("delivery causes")
            .insert(source, original.expect("delivery failure"));
        failure.source = Some(source);
        if !self.reporter.report(failure) {
            // The supervisor may have drained this event as the inbox closed.
            let returned = self
                .sources
                .pending
                .lock()
                .expect("delivery causes")
                .remove(&source);
            drop(returned);
        }
    }
    fn finish_delivery(&self, source: SourceId) -> TaskDisposal {
        let failure = self
            .sources
            .pending
            .lock()
            .expect("delivery causes")
            .remove(&source)
            .expect("original delivery");
        Box::new(failure)
    }
    fn abandon_deliveries(&self) -> TaskDisposal {
        Box::new(std::mem::take(
            &mut *self.sources.pending.lock().expect("delivery causes"),
        ))
    }
    fn job(&self, request: TaskJobRequest) -> TaskJob {
        let TaskJobRequest {
            descriptor,
            input,
            ingress,
            signals,
            reports,
            executor,
            handoff,
            permission,
            stopped,
            retirement,
            statistics,
            dynamic_filters,
            scan_sources,
            #[cfg(novarocks_dev_controls)]
            read,
        } = request;
        let task = descriptor.identity();
        let measurements = Arc::new(control::Measurements::new(self.preparer.cpu_timers()));
        let info_update_interval = statistics.info_update_interval();
        let (statistics, final_statistics) = statistics.bind(measurements.clone());
        statistics.bind_info_source(measurements.clone());
        let control = Control::new(
            task,
            signals,
            reports.proposals(),
            self.sources.clone(),
            measurements.clone(),
        );
        let owner: Arc<dyn TaskExecutionPort> = control.clone();
        let exit_wake = Arc::new(ExitWake::default());
        let waker = Waker::from(exit_wake.clone());
        let work = PreparationWork {
            #[cfg(novarocks_dev_controls)]
            read,
            input,
            view: TaskPreparationView::from_task(&owner),
            control: Arc::new(
                TaskExecutionControl::from_owner(task, owner, TaskFailurePhase::Execution)
                    .expect("admitted Task"),
            ),
            scan_sources,
            descriptor,
            statistics: statistics.clone(),
            dynamic_filters,
            final_statistics,
            exit_wake: waker.clone(),
        };
        let (reply, result) = oneshot::channel();
        let job = Job {
            data: self.data.clone(),
            task,
            control: control.clone(),
            reports,
            executor,
            blocking: JobScope::new(move |jobs| handoff(jobs)),
            statistics: statistics.clone(),
            measurements,
            info_update_interval,
            exit_wake,
            waker,
        };
        let preparer = self.preparer.clone();
        let preparing = control.clone();
        let compile: Compile = Box::new(move || {
            preparing.enter(Stage::Preparing);
            let _ingress = ingress;
            preparer.prepare(work, &preparing.signals.stop())
        });
        TaskJob {
            statistics,
            control,
            run: Box::pin(job.run(result, permission, stopped, retirement)),
            prepare: Box::new(move |dispatch| {
                let outcome = match dispatch {
                    PreparationDispatch::Closed => Preparation::Closed(compile),
                    PreparationDispatch::Withdrawn => Preparation::Withdrawn(compile),
                    PreparationDispatch::Run(running) => match compile() {
                        Ok(task) => Preparation::Ready(task),
                        Err(mut failure) => {
                            if let Some(rollback) = failure.rollback.take() {
                                failure.rollback = Some(Box::new(HeldRollback {
                                    rollback,
                                    _held: running.pending_rollback(),
                                }));
                            }
                            Preparation::Failed(Box::new(failure))
                        }
                    },
                };
                let _ = reply.send(outcome);
            }),
        }
    }
}

/// Project one actual application into its operation refusal and Task proposal.
struct Updates {
    endpoints: Arc<dyn TaskEndpoints>,
    control: Arc<Control>,
}
impl novarocks_worker::TaskUpdates for Updates {
    fn apply(
        &self,
        domain: &TaskDomainUpdate,
        operation: TaskOperationId,
    ) -> Result<TaskDomainApplication, Box<TaskUpdateFailure>> {
        let result = match domain {
            TaskDomainUpdate::OpenExchangeEdges { .. } => {
                self.endpoints.open_edges(domain, operation)
            }
            TaskDomainUpdate::CloseExchangeDestination { .. } => {
                self.endpoints.withdraw(domain, operation)
            }
            TaskDomainUpdate::SplitAssignment(_) => self.endpoints.apply_splits(domain, operation),
            TaskDomainUpdate::TaskDynamicFilter { .. } => {
                self.endpoints.apply_filter(domain, operation)
            }
        };
        result.map_err(|failure| {
            let refusal = TaskUpdateRefusal::Domain(Box::new(DomainRefusal {
                outcome: crate::task_domain_execution::failure_outcome(&failure),
                failure: failure.operation_failure(),
            }));
            let proposal = self.control.prepare(TaskConclusionProposal::Failed {
                cause: failure.into_failure(),
                phase: TaskFailurePhase::Execution,
            });
            Box::new(TaskUpdateFailure { refusal, proposal })
        })
    }
}
struct Job {
    data: Arc<crate::NodeData>,
    task: TaskIdentity,
    reports: TaskReports,
    control: Arc<Control>,
    statistics: TaskStatisticsProducer,
    measurements: Arc<control::Measurements>,
    info_update_interval: std::time::Duration,
    executor: JobExecutor,
    blocking: JobScope<(), ()>,
    exit_wake: Arc<ExitWake>,
    waker: Waker,
}

impl Job {
    /// The join, not the value channel, is the exit receipt for each step.
    async fn step<T: Send + 'static>(
        &mut self,
        stage: Stage,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> Option<T> {
        self.control.enter(stage);
        let (tx, mut rx) = oneshot::channel();
        assert!(
            self.blocking
                .spawn_blocking(&self.executor, (), move || {
                    let _ = tx.send(work());
                })
                .is_ok()
        );
        match self.blocking.next().await.expect("one execution step").1 {
            Ok(()) => Some(rx.try_recv().expect("completed step")),
            Err(error) => {
                tracing::error!(task=%self.task,?stage,%error,"Task execution step failed");
                if !matches!(stage, Stage::Removing | Stage::Disposing) {
                    self.control.fail(
                        TaskFailurePhase::Execution,
                        ExecutionFault("Task execution step failed"),
                    );
                }
                None
            }
        }
    }
    // Design: ADR-0387 (docs/adr/ADR-0387-runners-own-operator-exit-and-stop-waits-only-for-local-work.md)
    /// Poll an exit until it completes. A poll may destroy drivers and data,
    /// so it runs on a blocking thread, which is free while the exit waits.
    async fn drive(
        &mut self,
        stage: Stage,
        poll: impl FnMut(&mut Context<'_>) -> Poll<()> + Send + 'static,
    ) {
        let mut poll = poll;
        loop {
            let waker = self.waker.clone();
            let turn = self
                .step(stage, move || {
                    match poll(&mut Context::from_waker(&waker)) {
                        Poll::Ready(()) => None,
                        Poll::Pending => Some(poll),
                    }
                })
                .await;
            let Some(Some(next)) = turn else {
                return;
            };
            poll = next;
            self.exit_wake.0.notified().await;
        }
    }
    fn disconnected(&self) {
        self.control.fail(
            TaskFailurePhase::Execution,
            ExecutionFault("Task decision channel closed"),
        );
        self.control.signal();
    }
    /// Before the outcome seals the statistics, so that the terminal status
    /// carries it.
    fn submit_final_diagnostics(&self) {
        let sample = self.measurements.final_diagnostics();
        let _ = self.statistics.submit_diagnostics(sample);
    }
    fn sent(&self, sent: bool) {
        if !sent {
            self.control.signal();
        }
    }
    async fn notify_stop(&mut self, kernel: Arc<dyn PreparedTask>) {
        let cause = self.control.cause().unwrap_or_else(|| {
            let failure = ExecutionFailure::from_domain(ExecutionFault(
                "Task owner stopped before publishing its decision",
            ));
            let fact = failure.failure_fact();
            TerminationDetail::Failed(TaskFailure::new_in_phase(
                fact,
                failure.safe_detail_for_fact(fact),
                TaskFailurePhase::Execution,
            ))
        });
        self.step(Stage::Notifying, move || kernel.notify_stop(cause))
            .await;
    }

    // Design: ADR-0378 (docs/adr/ADR-0378-run-worker-node-executions-with-one-writer.md)
    async fn run(
        mut self,
        result: oneshot::Receiver<Preparation>,
        permission: oneshot::Receiver<()>,
        ack: oneshot::Receiver<()>,
        mode: oneshot::Receiver<TaskIngressRetirement>,
    ) {
        let prepared = match result.await {
            Ok(Preparation::Ready(prepared)) => prepared,
            Ok(Preparation::Failed(failure)) => {
                let PreparationFailure { failure, rollback } = *failure;
                self.control.submit(TaskConclusionProposal::Failed {
                    phase: TaskFailurePhase::Preparation,
                    cause: failure.into_failure(),
                });
                if let Some(mut rollback) = rollback {
                    self.drive(Stage::Disposing, move |cx| rollback.poll_rollback(cx))
                        .await;
                }
                self.submit_final_diagnostics();
                return;
            }
            Ok(Preparation::Withdrawn(work)) => {
                self.step(Stage::Disposing, move || drop(work)).await;
                return;
            }
            Ok(Preparation::Closed(work)) => {
                self.control.fail(
                    TaskFailurePhase::Preparation,
                    ExecutionFault("Task preparation queue closed"),
                );
                self.step(Stage::Disposing, move || drop(work)).await;
                return;
            }
            Err(_) => {
                self.control.fail(
                    TaskFailurePhase::Preparation,
                    ExecutionFault("Task preparation panicked"),
                );
                return;
            }
        };
        let mut stopped = prepared.take_stopped();
        self.sent(
            self.reports.installed(
                Arc::new(Updates {
                    endpoints: prepared.endpoints(),
                    control: self.control.clone(),
                }),
                prepared
                    .take_installation()
                    .offer(self.task, self.data.clone()),
            ),
        );
        self.sent(self.reports.ready());
        self.control.enter(Stage::AwaitStart);
        let stop = self.control.signals.stop();
        let start = tokio::select! {
            biased;
            _=stop.stopped()=>false,
            decision=permission=>match decision{Ok(())=>true,Err(_)=>{self.disconnected();false}}
        };
        let kernel = prepared.clone();
        let check = stop.clone();
        let started = self
            .step(
                if start {
                    Stage::Starting
                } else {
                    Stage::Skipping
                },
                move || {
                    if start && !check.is_stopped() {
                        kernel.start()
                    } else {
                        kernel.finish_without_start();
                        StartOutcome::Unstarted
                    }
                },
            )
            .await;
        let mut notified = false;
        if started != Some(StartOutcome::Submitted) {
            // The executor has none of these runners, so this job finishes
            // them. A start that panicked can leave some behind too.
            if stop.is_stopped() {
                notified = true;
                self.notify_stop(prepared.clone()).await;
            }
            let kernel = prepared.clone();
            self.drive(Stage::Skipping, move |cx| kernel.poll_unstarted(cx))
                .await;
        }
        let sampler = self.statistics.memory_sampler();
        let mut sample = tokio::time::interval(METRIC_PUBLISH_MIN_INTERVAL);
        sample.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // Diagnostics have a period of their own, chosen by the coordinator.
        let mut info = tokio::time::interval(self.info_update_interval);
        info.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let result = loop {
            self.control.enter(Stage::Running);
            tokio::select! {
                biased;
                _=stop.stopped(),if !notified=>{
                    notified=true;
                    self.notify_stop(prepared.clone()).await;
                }
                outcome=&mut stopped=>match outcome{
                    Ok(result)=>break result,
                    Err(_)=>{
                        let cause=ExecutionFailure::from_domain(ExecutionFault("Task group stop signal lost"));
                        self.control.submit(TaskConclusionProposal::Failed{cause:cause.clone(),phase:TaskFailurePhase::Execution});
                        break Err(cause)
                    }
                },
                _=sample.tick(),if sampler.is_some()=>sampler.as_ref().expect("sampled Task").sample(),
                _=info.tick()=>{
                    let _=self.statistics.submit_diagnostics(self.measurements.diagnostics());
                }
            }
        };
        self.control.signals.begin_cleanup();
        self.control.enter(Stage::AwaitStopped);
        self.sent(self.reports.drivers_stopped());
        if ack.await.is_err() {
            self.disconnected()
        }
        // The last driver can finish before the writer processes its
        // preceding failure proposal. The acknowledgement covers both.
        if !notified && stop.is_stopped() {
            self.notify_stop(prepared.clone()).await;
        }
        self.submit_final_diagnostics();
        let kernel = prepared.clone();
        let outcome = self
            .step(Stage::Retiring, move || kernel.retire_execution(result))
            .await
            .unwrap_or(ExecutionOutcome {
                intent: TerminalIntent::FinishExistingTermination { output: None },
                counters: None,
                final_memory: None,
                final_split_progress: Default::default(),
                final_statistics: None,
            });
        self.control.enter(Stage::AwaitRetirement);
        self.sent(self.reports.outcome(outcome));
        let retirement = mode.await.unwrap_or_else(|_| {
            self.disconnected();
            TaskIngressRetirement::FailureStop
        });
        self.step(Stage::Removing, move || {
            prepared.retire_receiver(retirement)
        })
        .await;
        self.control.enter(Stage::Exited);
    }
}
#[cfg(test)]
pub(crate) mod tests;
