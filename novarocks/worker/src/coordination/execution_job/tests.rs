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

use super::*;
use crate::PreparedTask;
use crate::{
    HostRejection, PreparationFailure, PreparationRollback, PreparedTaskInstallation,
    StoppedExecution, TaskEndpoints, TaskExecutionMetrics, TaskPreparationLimits,
    TaskProtocolEvent, TaskProtocolObserver, WorkerIngressBacking,
    coordination::{message::Inbox, preparation::Pool},
};
use novarocks_execution::runtime::{
    execution_health::{ExecutionExitOrigin, ExecutionExitStage, ExecutionHealth},
    termination::Termination,
};
use novarocks_execution_types::{
    AttemptId, CancelReason, ExchangeTopology, FragmentSinkKind, FrozenBytes, NodeExecutionRef,
    QueryExecutionId, QueryId, StageId, TaskConclusion, TaskDomainApplication, TaskDomainUpdate,
    TaskId, TaskOperationId, task_execution::creation::PreparedTaskFacts,
};
use novarocks_resource_api::stop::StopToken;
use novarocks_worker_decisions::retention::MonotonicInstant;
use std::{
    num::NonZeroUsize,
    sync::{
        Condvar, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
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
    pub(crate) launch: Gate,
    pub(crate) apply: Gate,
    pub(crate) applying: Notify,
    pub(crate) withdrawn: AtomicUsize,
    pub(crate) aborted: AtomicUsize,
    pub(crate) releases: AtomicUsize,
    pub(crate) root: Option<Arc<crate::root_result_channel::RootResultChannel>>,
    pub(crate) panic: Option<Stage>,
    pub(crate) stops: Mutex<Option<oneshot::Sender<StoppedExecution>>>,
    pub(crate) history: Mutex<Vec<Stage>>,
    pub(crate) retired: Mutex<Option<TaskIngressRetirement>>,
    pub(crate) drops: AtomicUsize,
    /// Makes the first exit poll wait and keeps its waker for the test.
    pub(crate) exit: Mutex<ExitGate>,
    /// Fails the preparation and leaves this work to the job.
    pub(crate) fail_preparation: std::sync::atomic::AtomicBool,
}
#[derive(Default)]
pub(crate) enum ExitGate {
    #[default]
    Open,
    Closed,
    Waiting(std::task::Waker),
}
impl Host {
    fn poll_exit_gate(&self, cx: &mut std::task::Context<'_>) -> std::task::Poll<()> {
        let mut gate = self.exit.lock().unwrap();
        if matches!(*gate, ExitGate::Open) {
            return std::task::Poll::Ready(());
        }
        *gate = ExitGate::Waiting(cx.waker().clone());
        self.started.notify_one();
        std::task::Poll::Pending
    }
    fn open_exit_gate(&self) {
        let gate = std::mem::take(&mut *self.exit.lock().unwrap());
        let ExitGate::Waiting(waker) = gate else {
            panic!("the exit was polled")
        };
        waker.wake();
    }
    fn record(&self, stage: Stage) {
        self.history.lock().unwrap().push(stage);
        assert_ne!(self.panic, Some(stage), "injected failure");
    }
    pub(crate) fn finish(&self) {
        if let Some(stop) = self.stops.lock().unwrap().take() {
            let _ = stop.send(Ok(()));
        }
    }
}
struct Fake(Arc<Host>);
/// A failed preparation that still has local work.
struct Leaving(Arc<Host>);
impl PreparationRollback for Leaving {
    fn poll_rollback(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<()> {
        std::task::ready!(self.0.poll_exit_gate(cx));
        self.0.record(Stage::Disposing);
        std::task::Poll::Ready(())
    }
}
impl Drop for Fake {
    fn drop(&mut self) {
        self.0.drops.fetch_add(1, Ordering::SeqCst);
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
impl TaskPreparer for Host {
    fn prepare(
        self: Arc<Self>,
        work: PreparationWork,
        _: &StopToken,
    ) -> Result<Arc<dyn PreparedTask>, PreparationFailure> {
        work.statistics.bind_split_sampler(|| {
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
        if self.hold_next.swap(false, Ordering::SeqCst) {
            self.before_install.notify_one();
            self.second.block();
            assert!(
                self.aborted.load(Ordering::SeqCst) > 0,
                "installation must see the revoked grant"
            );
            self.refused.store(true, Ordering::SeqCst);
            return Err(PreparationFailure {
                failure: crate::HostRejection::from_domain(
                    novarocks_execution_types::TaskFailureCategory::Internal,
                    ExecutionFault("test installation fenced"),
                ),
                rollback: None,
            });
        }
        self.entered.notify_one();
        self.prepare.block();
        self.record(Stage::Preparing);
        if self.fail_preparation.load(Ordering::SeqCst) {
            return Err(PreparationFailure {
                failure: crate::HostRejection::from_domain(
                    novarocks_execution_types::TaskFailureCategory::Internal,
                    ExecutionFault("failed with a producer still running"),
                ),
                rollback: Some(Box::new(Leaving(self.clone()))),
            });
        }
        Ok(Arc::new(Fake(self)))
    }
    fn close_node_execution_admission(&self, _: NodeExecutionRef) {}
    fn abort_node_execution_admission(&self, _: NodeExecutionRef) {
        self.aborted.fetch_add(1, Ordering::SeqCst);
    }
    fn forget_node_execution_admission(&self, _: NodeExecutionRef) {}
    fn retains_normal_close(&self, _: NodeExecutionRef) -> bool {
        false
    }
}
impl TaskEndpoints for Host {
    fn open_edges(
        &self,
        _: &TaskDomainUpdate,
        _: TaskOperationId,
    ) -> Result<TaskDomainApplication, HostRejection> {
        unreachable!()
    }
    fn withdraw(
        &self,
        _: &TaskDomainUpdate,
        _: TaskOperationId,
    ) -> Result<TaskDomainApplication, HostRejection> {
        self.withdrawn.fetch_add(1, Ordering::SeqCst);
        Ok(TaskDomainApplication::Applied)
    }
    fn apply_splits(
        &self,
        domain: &TaskDomainUpdate,
        _: TaskOperationId,
    ) -> Result<TaskDomainApplication, HostRejection> {
        let TaskDomainUpdate::SplitAssignment(input) = domain else {
            unreachable!()
        };
        self.applying.notify_one();
        self.apply.block();
        Ok(TaskDomainApplication::Split {
            watermark: novarocks_execution_types::SplitWatermark::empty()
                .apply_offer(input.offer()),
            no_demand: true,
        })
    }
    fn apply_filter(
        &self,
        _: &TaskDomainUpdate,
        _: TaskOperationId,
    ) -> Result<TaskDomainApplication, HostRejection> {
        unreachable!()
    }
}
impl PreparedTask for Fake {
    fn take_installation(&self) -> PreparedTaskInstallation {
        PreparedTaskInstallation::new(
            PreparedTaskFacts::new(FragmentSinkKind::Result),
            self.0.root.clone(),
        )
        .unwrap()
        .with_withdrawable_edges(
            [novarocks_execution_types::ExchangeEdgeId::from_physical_ordinal(1).unwrap()].into(),
        )
    }
    fn take_stopped(&self) -> oneshot::Receiver<StoppedExecution> {
        let (tx, rx) = oneshot::channel();
        *self.0.stops.lock().unwrap() = Some(tx);
        rx
    }
    fn endpoints(&self) -> Arc<dyn TaskEndpoints> {
        self.0.clone()
    }
    fn start(&self) -> StartOutcome {
        self.0.started.notify_one();
        self.0.launch.block();
        self.0.record(Stage::Starting);
        StartOutcome::Submitted
    }
    fn finish_without_start(&self) {
        self.0.record(Stage::Skipping);
    }
    fn poll_unstarted(&self, cx: &mut std::task::Context<'_>) -> std::task::Poll<()> {
        std::task::ready!(self.0.poll_exit_gate(cx));
        self.0.finish();
        std::task::Poll::Ready(())
    }
    fn notify_stop(&self, _: TerminationDetail) {
        self.0.finish();
        self.0.record(Stage::Notifying);
    }
    fn retire_execution(&self, _: StoppedExecution) -> ExecutionOutcome {
        self.0.record(Stage::Retiring);
        ExecutionOutcome {
            // Only a started Root Task can have produced its output.
            intent: if self.0.root.is_some()
                && self.0.history.lock().unwrap().contains(&Stage::Starting)
            {
                TerminalIntent::SuccessfulProduction {
                    completed_output: novarocks_execution_types::TaskOutputFacts::new(true),
                }
            } else {
                TerminalIntent::FinishExistingTermination { output: None }
            },
            normal_close_validated: false,
            final_memory: None,
            final_split_progress: Default::default(),
            final_statistics: None,
        }
    }
    fn retire_receiver(&self, mode: TaskIngressRetirement) -> Result<(), HostRejection> {
        assert!(self.0.retired.lock().unwrap().replace(mode).is_none());
        self.0.record(Stage::Removing);
        Ok(())
    }
}

struct Run {
    pool: Pool,
    health: Arc<ExecutionHealth>,
    host: Arc<Host>,
    inbox: Inbox,
    execution: Execution,
    jobs: JobScope<NodeJob, ()>,
}
impl Run {
    fn new(panic: Option<Stage>, paused: bool) -> Self {
        let pool = Pool::start(TaskPreparationLimits::try_new(1).unwrap()).unwrap();
        pool.queue.pause(paused);
        let host = Arc::new(Host {
            panic,
            ..Default::default()
        });
        let health = Arc::new(ExecutionHealth::for_worker());
        let ports = Arc::new(TaskExecutionPorts::new(
            Termination::worker(Duration::from_secs(1)),
            host.clone(),
            host.clone(),
            health.clone(),
        ));
        ports
            .local_activity()
            .bind_node(|| MonotonicInstant::ORIGIN, || {});
        let service = ExecutionService {
            preparer: host.clone(),
            queue: pool.queue.clone(),
            ports,
            executor: JobExecutor::data(tokio::runtime::Handle::current()),
            handoff: Arc::new(|_| panic!("lost step")),
        };
        let mut jobs = JobScope::new(|_| {});
        let inbox = Inbox::default();
        let task = TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(1, 3), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let execution = service.accept(
            &inbox.sender,
            Arc::default(),
            &mut jobs,
            Accepted {
                #[cfg(novarocks_dev_controls)]
                binding: Arc::new(crate::coordination::publication::TaskReadBinding::new(task)),
                bytes: 712,
                descriptor: Arc::new(TaskDescriptor::new(
                    task,
                    novarocks_cluster_types::testkit::coordinator_process_id(),
                    NonZeroUsize::MIN,
                    ExchangeTopology::default(),
                )),
                input: TaskCreationInput::new(FrozenBytes::freeze_encoded(vec![1])),
                ingress: WorkerIngressResponsibility::from_admitted(host.clone()),
            },
        );
        Self {
            pool,
            health,
            host,
            inbox,
            execution,
            jobs,
        }
    }
    fn stop(&self) {
        self.execution.control.publish(
            1,
            TaskConclusion::Terminated(TerminationDetail::Canceled(
                CancelReason::UpstreamNoLongerNeeded,
            )),
            None,
        );
        self.execution.control.signal()
    }
    async fn next(&mut self) -> NodeMessage {
        loop {
            if let Some(message) = self.inbox.next_in_batch() {
                return message;
            }
            self.inbox.ready().await;
            self.inbox.mark_batch();
        }
    }
    async fn installed(&mut self) {
        assert!(matches!(self.next().await, NodeMessage::Installed { .. }));
        assert!(matches!(self.next().await, NodeMessage::ReadyToRun { .. }));
    }
    async fn join(mut self, drops: usize) {
        let (key, result) = self.jobs.next().await.unwrap();
        assert_eq!(key, NodeJob::Execute(self.execution.control.task));
        result.unwrap();
        self.execution.control.finished();
        assert_eq!(self.host.drops.load(Ordering::SeqCst), drops);
        assert!(self.jobs.is_empty());
        self.pool.join();
    }
}
#[tokio::test]
async fn queued_stop_returns_position_and_bytes_before_disposal() {
    let run = Run::new(None, true);
    let usage = run.pool.queue.usage();
    assert_eq!((usage.waiting, usage.waiting_bytes), (1, 712));
    run.stop();
    let usage = run.pool.queue.usage();
    assert_eq!((usage.waiting, usage.waiting_bytes), (0, 0));
    assert!(run.host.history.lock().unwrap().is_empty());
    run.join(0).await;
}
#[tokio::test]
async fn rollback_releases_the_thread_but_keeps_the_preparation_until_cleanup() {
    let pool = Pool::start(TaskPreparationLimits::try_new(1).unwrap()).unwrap();
    struct Done;
    impl PreparationRollback for Done {
        fn poll_rollback(&mut self, _: &mut std::task::Context<'_>) -> std::task::Poll<()> {
            std::task::Poll::Ready(())
        }
    }
    let (tx, rx) = oneshot::channel();
    let (next, done) = oneshot::channel();
    pool.queue.enqueue(
        crate::coordination::writer::tests::task(1),
        712,
        Box::new(|| {
            Err(PreparationFailure {
                failure: crate::HostRejection::from_domain(
                    novarocks_execution_types::TaskFailureCategory::Internal,
                    ExecutionFault("failed after kernel preparation"),
                ),
                rollback: Some(Box::new(Done)),
            })
        }),
        tx,
    );
    let Preparation::Failed(failure) = rx.await.unwrap() else {
        panic!("rollback expected")
    };
    pool.queue.enqueue(
        crate::coordination::writer::tests::task(2),
        15,
        Box::new(|| {
            Err(PreparationFailure {
                failure: crate::HostRejection::from_domain(
                    novarocks_execution_types::TaskFailureCategory::Internal,
                    ExecutionFault("failed before kernel preparation"),
                ),
                rollback: None,
            })
        }),
        next,
    );
    assert!(matches!(done.await, Ok(Preparation::Failed(_))));
    let usage = pool.queue.usage();
    assert_eq!(
        (
            usage.running,
            usage.disposing,
            usage.retained_bytes,
            usage.exited
        ),
        (0, 1, 712, 1)
    );
    let mut rollback = failure.rollback.unwrap();
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(rollback.poll_rollback(&mut cx).is_ready());
    assert_eq!(pool.queue.usage().retained_bytes, 712);
    drop(rollback);
    let usage = pool.queue.usage();
    assert_eq!(
        (usage.disposing, usage.retained_bytes, usage.exited),
        (0, 0, 2)
    );
    pool.join();
}

#[tokio::test]
async fn compilation_panic_reports_only_the_original_task_and_keeps_the_thread_alive() {
    let mut run = Run::new(Some(Stage::Preparing), false);
    run.host.prepare.release();
    assert!(matches!(run.next().await, NodeMessage::Proposals { .. }));
    let (tx, rx) = oneshot::channel();
    run.pool.queue.enqueue(
        run.execution.control.task,
        0,
        Box::new(|| panic!("second compilation")),
        tx,
    );
    assert!(matches!(rx.await, Ok(Preparation::Panicked)));
    run.join(0).await;
}

async fn exercise(stop: Stage, disconnect: Option<Stage>, panic: Option<Stage>) {
    let mut run = Run::new(panic, false);
    run.host.entered.notified().await;
    if stop == Stage::Preparing {
        run.stop()
    }
    run.host.prepare.release();
    run.installed().await;
    let start = run.execution.waits.start.take().unwrap();
    if disconnect == Some(Stage::AwaitStart) {
        drop(start)
    } else if stop == Stage::AwaitStart {
        run.stop()
    } else if stop != Stage::Preparing {
        start.send(()).unwrap();
        if stop == Stage::Starting {
            run.stop()
        } else {
            run.host.launch.release();
            run.host.started.notified().await;
            if stop == Stage::Running {
                run.stop()
            } else {
                run.host.finish()
            }
        }
    }
    let mut failures = 0;
    let mut stopped = false;
    loop {
        match run.next().await {
            NodeMessage::Proposals { .. } => failures += 1,
            NodeMessage::DriversStopped { .. } => {
                assert!(!stopped);
                stopped = true;
                let ack = run.execution.waits.stopped.take().unwrap();
                if stop == Stage::AwaitStopped {
                    // Commit the preceding stop only after the group has
                    // signaled, before acknowledging the writer's decision.
                    run.stop()
                }
                if disconnect == Some(Stage::AwaitStopped) {
                    drop(ack)
                } else {
                    ack.send(()).unwrap()
                }
            }
            NodeMessage::ExecutionOutcome { .. } => {
                assert!(stopped);
                let mode = run.execution.waits.retirement.take().unwrap();
                if disconnect == Some(Stage::AwaitRetirement) {
                    drop(mode)
                } else {
                    mode.send(TaskIngressRetirement::Remove).unwrap()
                }
                break;
            }
            _ => panic!("unexpected task message"),
        }
    }
    let host = run.host.clone();
    run.join(1).await;
    let history = host.history.lock().unwrap();
    let activated = if matches!(stop, Stage::Preparing | Stage::AwaitStart | Stage::Starting) {
        Stage::Skipping
    } else {
        Stage::Starting
    };
    assert_eq!(history[1], activated);
    if matches!(stop, Stage::Running | Stage::AwaitStopped) {
        let before_retirement = history.iter().position(|s| *s == Stage::Retiring).unwrap();
        assert_eq!(history[before_retirement - 1], Stage::Notifying);
        assert_eq!(
            history.iter().filter(|&&s| s == Stage::Notifying).count(),
            1
        );
    }
    assert_eq!(history.iter().filter(|&&s| s == Stage::Retiring).count(), 1);
    assert_eq!(history.last(), Some(&Stage::Removing));
    assert_eq!(
        *host.retired.lock().unwrap(),
        Some(TaskIngressRetirement::Remove)
    );
    if panic.is_some() && panic != Some(Stage::Removing) {
        assert!(failures > 0);
    }
}
#[tokio::test]
async fn stop_during_compilation_before_or_after_permission_running_and_after_group_stop() {
    for stop in [
        Stage::Preparing,
        Stage::AwaitStart,
        Stage::Starting,
        Stage::Running,
        Stage::AwaitStopped,
    ] {
        exercise(stop, None, None).await
    }
}
#[tokio::test]
async fn each_disconnected_answer_still_removes_the_original_receiver() {
    for stage in [
        Stage::AwaitStart,
        Stage::AwaitStopped,
        Stage::AwaitRetirement,
    ] {
        exercise(
            if stage == Stage::AwaitStart {
                stage
            } else {
                Stage::Retiring
            },
            Some(stage),
            None,
        )
        .await
    }
}
#[tokio::test]
async fn panics_do_not_consume_the_prepared_task_or_skip_receiver_cleanup() {
    for stage in [
        Stage::Starting,
        Stage::Skipping,
        Stage::Notifying,
        Stage::Retiring,
        Stage::Removing,
    ] {
        exercise(
            if stage == Stage::Skipping {
                Stage::AwaitStart
            } else {
                Stage::Running
            },
            None,
            Some(stage),
        )
        .await
    }
}
#[tokio::test]
async fn a_lost_group_stop_signal_fails_the_task_and_still_retires_it() {
    let mut run = Run::new(None, false);
    run.host.prepare.release();
    run.installed().await;
    run.execution.waits.start.take().unwrap().send(()).unwrap();
    run.host.launch.release();
    run.host.started.notified().await;
    drop(run.host.stops.lock().unwrap().take().unwrap());
    let host = finish_job(run, 1).await;
    assert_eq!(host.history.lock().unwrap().last(), Some(&Stage::Removing));
}

/// Answer the writer's part of a retirement and return the failures seen.
async fn finish_job(mut run: Run, failures: usize) -> Arc<Host> {
    let mut seen = 0;
    loop {
        match run.next().await {
            NodeMessage::Proposals { .. } => seen += 1,
            NodeMessage::DriversStopped { .. } => {
                run.execution
                    .waits
                    .stopped
                    .take()
                    .unwrap()
                    .send(())
                    .unwrap();
            }
            NodeMessage::ExecutionOutcome { .. } => {
                let mode = run.execution.waits.retirement.take().unwrap();
                mode.send(TaskIngressRetirement::Remove).unwrap();
                break;
            }
            _ => panic!("unexpected task message"),
        }
    }
    assert_eq!(seen, failures);
    let host = run.host.clone();
    run.join(1).await;
    host
}

/// The only blocking thread must be free while an exit waits.
fn on_one_blocking_thread(body: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap()
        .block_on(body);
}

#[test]
fn unstarted_runners_leave_without_holding_a_blocking_thread() {
    on_one_blocking_thread(async {
        let mut run = Run::new(None, false);
        *run.host.exit.lock().unwrap() = ExitGate::Closed;
        run.host.prepare.release();
        run.installed().await;
        run.stop();
        run.host.started.notified().await;
        tokio::task::spawn_blocking(|| ()).await.unwrap();
        assert!(run.jobs.try_next().is_none());
        run.host.open_exit_gate();
        let host = finish_job(run, 0).await;
        assert_eq!(
            *host.history.lock().unwrap(),
            [
                Stage::Preparing,
                Stage::Skipping,
                Stage::Notifying,
                Stage::Retiring,
                Stage::Removing
            ]
        );
    });
}

#[test]
fn a_failed_preparation_is_submitted_before_its_rollback_waits() {
    on_one_blocking_thread(async {
        let mut run = Run::new(None, false);
        *run.host.exit.lock().unwrap() = ExitGate::Closed;
        run.host.fail_preparation.store(true, Ordering::SeqCst);
        run.host.prepare.release();
        run.host.started.notified().await;
        assert!(matches!(run.next().await, NodeMessage::Proposals { .. }));
        tokio::task::spawn_blocking(|| ()).await.unwrap();
        assert!(run.jobs.try_next().is_none());
        run.host.open_exit_gate();
        let host = run.host.clone();
        run.join(0).await;
        assert_eq!(
            *host.history.lock().unwrap(),
            [Stage::Preparing, Stage::Disposing]
        );
    });
}

#[tokio::test]
async fn a_root_execution_fault_is_queued_when_it_happens() {
    let mut run = Run::new(None, false);
    run.host.prepare.release();
    run.installed().await;
    let origin = ExecutionExitOrigin::TaskWithoutPhase(run.execution.control.task);
    let fact = ExecutionFault("producer turn panicked").failure_fact();
    // No job step may stand between the fault and the node's queue: the
    // producer's own end follows at once.
    run.health
        .report_unresolved(origin, ExecutionExitStage::Execution, fact);
    run.inbox.mark_batch();
    assert!(matches!(
        run.inbox.next_in_batch(),
        Some(NodeMessage::Proposals { .. })
    ));
    run.stop();
    finish_job(run, 0).await;
}
