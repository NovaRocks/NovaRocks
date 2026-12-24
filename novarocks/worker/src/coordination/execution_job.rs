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
use super::{
    dynamic_filters::{TaskDynamicFilterProducer, TaskDynamicFilters},
    jobs::{ExecutionWaits, NodeJob},
    message::{NodeMessage, Sender},
    ports::{
        ExecutionOutcome, PreparationFailure, PreparationWork, PreparedTask, StartOutcome,
        TaskPreparer,
    },
    preparation::{Preparation, Queue},
    shared::JobHandoff,
    statistics::TaskStatisticsProducer,
};
use crate::{
    METRIC_PUBLISH_MIN_INTERVAL, TaskExecutionPorts, TaskIngressRetirement, TaskPreparationView,
    TaskScanSourceIssuer, WorkerIngressResponsibility,
};
pub(crate) use control::Control;
use novarocks_coordination_runtime::{JobExecutor, JobScope};
use novarocks_execution::runtime::{
    task::ExecutionFailure,
    task_control::{TaskExecutionControl, TaskExecutionPort},
};
use novarocks_execution_types::{
    TaskConclusionPort, TaskConclusionProposal, TaskCreationInput, TaskDescriptor, TaskFailure,
    TaskFailurePhase, TaskIdentity, TerminationDetail,
    failure::{FailureClass, FailureFact, FailureProjection},
};
use novarocks_worker_decisions::node_execution::TerminalIntent;
use std::{
    sync::{Arc, atomic::AtomicU64},
    task::{Context, Poll, Wake, Waker},
};
use tokio::sync::{Notify, oneshot};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Stage {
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

#[derive(Debug)]
pub(crate) struct ExecutionFault(pub &'static str);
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
    pub preparer: Arc<dyn TaskPreparer>,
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
        ids: Arc<AtomicU64>,
        jobs: &mut JobScope<NodeJob, ()>,
        accepted: Accepted,
    ) -> Execution {
        let Accepted {
            #[cfg(novarocks_dev_controls)]
            binding,
            descriptor,
            input,
            ingress,
            bytes,
        } = accepted;
        let task = descriptor.identity();
        let control = Control::new(
            task,
            self.ports.local_activity().task(task),
            self.ports.execution_health(),
            sender,
            self.queue.clone(),
            ids,
        );
        let owner: Arc<dyn TaskExecutionPort> = control.clone();
        let (statistics, final_statistics) =
            TaskStatisticsProducer::new(task, sender.clone(), control.measurements.clone());
        let (dynamic_filters, filters) = TaskDynamicFilterProducer::new(task, sender.clone());
        let exit_wake = Arc::new(ExitWake::default());
        let waker = Waker::from(exit_wake.clone());
        let work = PreparationWork {
            #[cfg(novarocks_dev_controls)]
            read: super::publication::TaskStatusRead(binding),
            input,
            view: TaskPreparationView::from_task(&owner),
            control: Arc::new(
                // Preparation reports through its result. This port is installed
                // in the kernel and reports failures of the executing Task.
                TaskExecutionControl::from_owner(task, owner, TaskFailurePhase::Execution)
                    .expect("admitted Task"),
            ),
            scan_sources: TaskScanSourceIssuer::new(
                task.query_execution_id(),
                descriptor.task_key(),
            ),
            descriptor,
            statistics: statistics.clone(),
            dynamic_filters,
            final_statistics,
            exit_wake: waker.clone(),
        };
        let (start, permission) = oneshot::channel();
        let (stopped, ack) = oneshot::channel();
        let (retirement, mode) = oneshot::channel();
        let (reply, result) = oneshot::channel();
        let handoff = self.handoff.clone();
        let job = Job {
            task,
            control: control.clone(),
            sender: sender.clone(),
            executor: self.executor.clone(),
            blocking: JobScope::new(move |jobs| handoff(jobs)),
            statistics: statistics.clone(),
            exit_wake,
            waker,
        };
        assert!(
            jobs.spawn(
                &self.executor,
                NodeJob::Execute(task),
                job.run(result, permission, ack, mode)
            )
            .is_ok()
        );
        let preparer = self.preparer.clone();
        let preparation = control.clone();
        self.queue.enqueue(
            task,
            bytes,
            Box::new(move || {
                preparation.enter(Stage::Preparing);
                let _ingress = ingress;
                preparer.prepare(work, &preparation.stop.view())
            }),
            reply,
        );
        Execution {
            control,
            statistics,
            filters,
            waits: ExecutionWaits {
                start: Some(start),
                stopped: Some(stopped),
                retirement: Some(retirement),
            },
        }
    }
}
struct Job {
    task: TaskIdentity,
    sender: Arc<Sender>,
    control: Arc<Control>,
    statistics: TaskStatisticsProducer,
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
    // Design: ADR-0383 (docs/adr/ADR-0383-runners-own-operator-exit-and-stop-waits-only-for-local-work.md)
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
    fn send(&self, message: NodeMessage) {
        if self.sender.send(message).is_err() {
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
        let task = self.task;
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
            Ok(Preparation::Panicked) | Err(_) => {
                self.control.fail(
                    TaskFailurePhase::Preparation,
                    ExecutionFault("Task preparation panicked"),
                );
                return;
            }
        };
        let mut stopped = prepared.take_stopped();
        self.send(NodeMessage::Installed {
            task,
            endpoints: prepared.endpoints(),
            installation: Box::new(prepared.take_installation()),
        });
        self.send(NodeMessage::ReadyToRun { task });
        self.control.enter(Stage::AwaitStart);
        let stop = self.control.stop.view();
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
                _=sample.tick(),if sampler.is_some()=>sampler.as_ref().expect("sampled Task").sample()
            }
        };
        self.control.local.begin_cleanup();
        self.control.enter(Stage::AwaitStopped);
        self.send(NodeMessage::DriversStopped { task });
        if ack.await.is_err() {
            self.disconnected()
        }
        // The last driver can finish before the writer processes its
        // preceding failure proposal. The acknowledgement covers both.
        if !notified && stop.is_stopped() {
            self.notify_stop(prepared.clone()).await;
        }
        let kernel = prepared.clone();
        let outcome = self
            .step(Stage::Retiring, move || kernel.retire_execution(result))
            .await
            .unwrap_or(ExecutionOutcome {
                intent: TerminalIntent::FinishExistingTermination { output: None },
                normal_close_validated: false,
                output_released: true,
                final_memory: None,
                final_split_progress: Default::default(),
                final_statistics: None,
            });
        self.control.enter(Stage::AwaitRetirement);
        self.send(NodeMessage::ExecutionOutcome {
            task,
            outcome: Box::new(outcome),
        });
        let retirement = mode.await.unwrap_or_else(|_| {
            self.disconnected();
            TaskIngressRetirement::Remove
        });
        self.step(Stage::Removing, move || {
            if let Err(error) = prepared.retire_receiver(retirement) {
                tracing::error!(%task,%error,"Task receiver cleanup failed");
            }
        })
        .await;
        self.control.enter(Stage::Exited);
    }
}
#[cfg(test)]
pub(crate) mod tests;
