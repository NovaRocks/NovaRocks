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
use crate::HostRejection;
use crate::PreparedTaskInstallation;
use novarocks_execution::runtime::termination::Termination;
use novarocks_execution_types::TaskIdentity;
use novarocks_execution_types::{
    AttemptId, FragmentSinkKind, QueryExecutionId, QueryId, StageId, TaskConclusion,
    TaskDomainApplication, TaskDomainUpdate, TaskId, TaskOperationId,
    task_execution::creation::PreparedTaskFacts,
};
use novarocks_resource_api::stop::StopToken;
use novarocks_worker::{
    JobEvent as NodeMessage, TaskExecutionMetrics, TaskExecutionPorts, TaskProtocolEvent,
    TaskProtocolObserver, WorkerIngressBacking, WorkerIngressResponsibility,
};

use std::{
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
    preparing: Mutex<std::sync::Weak<TaskExecutionControl>>,
    pub(crate) entered: Notify,
    pub(crate) prepare: Gate,
    pub(crate) started: Notify,
    pub(crate) launch: Gate,
    pub(crate) panic: Option<Stage>,
    pub(crate) stops: Mutex<Option<oneshot::Sender<StoppedExecution>>>,
    pub(crate) history: Mutex<Vec<Stage>>,
    pub(crate) retired: Mutex<Option<TaskIngressRetirement>>,
    pub(crate) drops: AtomicUsize,
    /// Makes the first exit poll wait and keeps its waker for the test.
    pub(crate) exit: Mutex<ExitGate>,
    /// Fails the preparation and leaves this work to the job.
    refuse_batch: std::sync::atomic::AtomicBool,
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
struct Fake(
    Arc<Host>,
    Mutex<Option<novarocks_worker::TaskStatisticsFinalizer>>,
);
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
    fn observe(&self, _: TaskProtocolEvent) {}
}
impl TaskPreparer for Host {
    fn prepare(
        self: Arc<Self>,
        work: PreparationWork,
        _: &StopToken,
    ) -> Result<Arc<dyn PreparedTask>, PreparationFailure> {
        *self.preparing.lock().unwrap() = Arc::downgrade(&work.control);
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
        Ok(Arc::new(Fake(
            self,
            Mutex::new(Some(work.final_statistics)),
        )))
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
        unreachable!()
    }
    fn apply_splits(
        &self,
        _: &TaskDomainUpdate,
        _: TaskOperationId,
    ) -> Result<TaskDomainApplication, HostRejection> {
        unreachable!()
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
        PreparedTaskInstallation::new(PreparedTaskFacts::new(FragmentSinkKind::Result), None)
            .unwrap()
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
        if self.0.refuse_batch.load(Ordering::Acquire) {
            self.0.record(Stage::Starting);
            return StartOutcome::Unstarted;
        }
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
        let finalizer = self.1.lock().unwrap().take().unwrap();
        let (_, _, _, counters) =
            finalizer.seal_execution(novarocks_worker::TaskTerminalStatistics {
                statistics: Vec::new(),
                truncated: false,
            });
        ExecutionOutcome {
            counters: Some(counters),
            intent: TerminalIntent::FinishExistingTermination { output: None },
            final_memory: None,
            final_split_progress: Default::default(),
            final_statistics: None,
        }
    }
    fn retire_receiver(&self, mode: TaskIngressRetirement) {
        assert!(self.0.retired.lock().unwrap().replace(mode).is_none());
        self.0.record(Stage::Removing);
    }
}

struct Run {
    probe: novarocks_worker::JobProbe,
    host: Arc<Host>,
}
impl Run {
    fn new(panic: Option<Stage>, paused: bool) -> Self {
        let host = Arc::new(Host {
            panic,
            ..Default::default()
        });
        let ports = Arc::new(TaskExecutionPorts::new(
            crate::task_execution_observation::WorkerTerminationObserver(Termination::worker(
                Duration::from_secs(1),
            )),
            host.clone(),
            host.clone(),
        ));
        let task = TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(1, 3), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let probe = novarocks_worker::JobProbe::new(
            Arc::new(WorkerTaskJobs::new(
                host.clone(),
                crate::NodeData::new(novarocks_execution_types::NodeExecutionRef::new(
                    task.query_execution_id(),
                    novarocks_cluster_types::testkit::coordinator_process_id(),
                    task.worker_process_id(),
                )),
            )),
            task,
            ports,
            WorkerIngressResponsibility::from_admitted(host.clone()),
            paused,
        );
        Self { host, probe }
    }
    fn stop(&self) {
        self.probe.stop()
    }
    async fn next(&mut self) -> NodeMessage {
        self.probe.event().await
    }
    async fn installed(&mut self) {
        assert!(matches!(self.next().await, NodeMessage::Installed));
        assert!(matches!(self.next().await, NodeMessage::ReadyToRun));
    }
    async fn join(self, drops: usize) {
        self.probe.join().await;
        assert_eq!(self.host.drops.load(Ordering::SeqCst), drops);
    }
}
#[tokio::test]
async fn queued_stop_returns_position_and_bytes_before_disposal() {
    let run = Run::new(None, true);
    let usage = run.probe.usage();
    assert_eq!((usage.waiting, usage.waiting_bytes), (1, 712));
    run.stop();
    let usage = run.probe.usage();
    assert_eq!((usage.waiting, usage.waiting_bytes), (0, 0));
    assert!(run.host.history.lock().unwrap().is_empty());
    run.join(0).await;
}
#[tokio::test]
async fn compilation_panic_reports_only_the_original_task_and_keeps_the_thread_alive() {
    let mut run = Run::new(Some(Stage::Preparing), false);
    run.host.prepare.release();
    assert!(matches!(run.next().await, NodeMessage::Proposals));
    run.probe.check_thread().await;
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
    let start = run.probe.start.take().unwrap();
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
            NodeMessage::Proposals => failures += 1,
            NodeMessage::DriversStopped => {
                assert!(!stopped);
                stopped = true;
                let ack = run.probe.stopped.take().unwrap();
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
            NodeMessage::ExecutionOutcome => {
                assert!(stopped);
                let mode = run.probe.retirement.take().unwrap();
                if disconnect == Some(Stage::AwaitRetirement) {
                    drop(mode)
                } else {
                    mode.send(TaskIngressRetirement::FailureStop).unwrap()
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
        Some(TaskIngressRetirement::FailureStop)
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
    run.probe.start.take().unwrap().send(()).unwrap();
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
            NodeMessage::Proposals => seen += 1,
            NodeMessage::DriversStopped => {
                run.probe.stopped.take().unwrap().send(()).unwrap();
            }
            NodeMessage::ExecutionOutcome => {
                let mode = run.probe.retirement.take().unwrap();
                mode.send(TaskIngressRetirement::FailureStop).unwrap();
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
        run.probe.assert_pending();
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
fn a_stop_after_permission_prevents_submission_and_waits_for_every_runner() {
    on_one_blocking_thread(async {
        let mut run = Run::new(None, false);
        *run.host.exit.lock().unwrap() = ExitGate::Closed;
        run.host.prepare.release();
        run.installed().await;

        // Hold the only blocking thread until the job consumes permission.
        let (release, held) = oneshot::channel();
        let (entered, wait) = oneshot::channel();
        let occupied = tokio::task::spawn_blocking(move || {
            entered.send(()).unwrap();
            held.blocking_recv().unwrap();
        });
        wait.await.unwrap();
        run.probe.start.take().unwrap().send(()).unwrap();
        while matches!(run.probe.stage(), Stage::Preparing | Stage::AwaitStart) {
            tokio::task::yield_now().await;
        }
        assert_eq!(run.probe.stage(), Stage::Starting);
        run.stop();
        release.send(()).unwrap();
        occupied.await.unwrap();

        run.host.started.notified().await;
        run.probe.assert_pending();
        run.probe.assert_no_reports();
        assert_eq!(
            *run.host.history.lock().unwrap(),
            [Stage::Preparing, Stage::Skipping, Stage::Notifying]
        );
        run.host.open_exit_gate();
        let host = finish_job(run, 0).await;
        assert_eq!(
            *host.retired.lock().unwrap(),
            Some(TaskIngressRetirement::FailureStop)
        );
    });
}

#[tokio::test]
async fn a_refused_batch_waits_for_unsubmitted_runners_before_reporting_stop() {
    let mut run = Run::new(None, false);
    run.host.refuse_batch.store(true, Ordering::Release);
    *run.host.exit.lock().unwrap() = ExitGate::Closed;
    run.host.prepare.release();
    run.installed().await;
    run.probe.start.take().unwrap().send(()).unwrap();
    run.host.started.notified().await;
    run.probe.assert_no_reports();
    run.probe.assert_pending();
    run.host.open_exit_gate();
    let host = finish_job(run, 0).await;
    assert_eq!(
        *host.history.lock().unwrap(),
        [
            Stage::Preparing,
            Stage::Starting,
            Stage::Retiring,
            Stage::Removing
        ]
    );
    assert_eq!(
        *host.retired.lock().unwrap(),
        Some(TaskIngressRetirement::FailureStop)
    );
}

#[test]
fn a_failed_preparation_is_submitted_before_its_rollback_waits() {
    on_one_blocking_thread(async {
        let mut run = Run::new(None, false);
        *run.host.exit.lock().unwrap() = ExitGate::Closed;
        run.host.fail_preparation.store(true, Ordering::SeqCst);
        run.host.prepare.release();
        run.host.started.notified().await;
        assert!(matches!(run.next().await, NodeMessage::Proposals));
        tokio::task::spawn_blocking(|| ()).await.unwrap();
        run.probe.assert_pending();
        let usage = run.probe.usage();
        assert_eq!(
            (usage.running, usage.disposing, usage.retained_bytes),
            (0, 1, 712)
        );
        run.probe.check_thread().await;
        assert_eq!(run.probe.usage().retained_bytes, 712);
        run.host.open_exit_gate();
        let host = run.host.clone();
        run.join(0).await;
        assert_eq!(
            *host.history.lock().unwrap(),
            [Stage::Preparing, Stage::Disposing]
        );
    });
}

#[derive(Debug)]
struct DeliveryError(Arc<()>);
impl std::fmt::Display for DeliveryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("private remote address")
    }
}
impl std::error::Error for DeliveryError {}
impl FailureProjection for DeliveryError {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        ExecutionFault("delivery error").failure_fact()
    }
}

fn delivery(probe: &novarocks_worker::JobProbe) -> std::sync::Weak<()> {
    let body = Arc::new(());
    let weak = Arc::downgrade(&body);
    probe
        .node()
        .delivery_failed(SharedFailureCause::new(DeliveryError(body)));
    weak
}

#[tokio::test]
async fn delivery_custody_ends_on_refused_enqueue_empty_roster_or_interrupted_assignment() {
    let mut run = Run::new(None, true);
    let empty = delivery(&run.probe);
    let source = run.probe.next_delivery().source.unwrap();
    drop(run.probe.node().finish_delivery(source));
    assert!(empty.upgrade().is_none());

    let partial = delivery(&run.probe);
    let source = run.probe.next_delivery().source.unwrap();
    run.probe.control().claim_delivery(source);
    let pending = delivery(&run.probe);
    run.probe.close_inbox();
    drop(run.probe.node().abandon_deliveries());
    assert!(pending.upgrade().is_none());
    assert!(partial.upgrade().is_some());
    drop(run.probe.control().discard(source));
    assert!(partial.upgrade().is_none());
    assert!(delivery(&run.probe).upgrade().is_none());
    run.stop();
    run.join(0).await;
}

#[tokio::test]
async fn delivery_publication_keeps_the_original_cause_and_only_safe_public_detail() {
    use novarocks_execution_types::AcceptedConclusion;
    use std::num::NonZeroU64;
    let mut run = Run::new(None, false);
    run.host.entered.notified().await;
    let kernel = run.host.preparing.lock().unwrap().upgrade().unwrap();
    let body = delivery(&run.probe);
    let proposal = run.probe.next_delivery();
    let source = proposal.source.unwrap();
    let TaskConclusion::Terminated(TerminationDetail::Failed(failure)) = &proposal.conclusion
    else {
        panic!("delivery failure")
    };
    assert!(!failure.detail().as_str().contains("private remote address"));
    let port = run.probe.control();
    port.claim_delivery(source);
    drop(run.probe.node().finish_delivery(source));
    port.publish(
        AcceptedConclusion::new(kernel.identity(), NonZeroU64::MIN, proposal.conclusion),
        Some(source),
    );
    let receipt = kernel.accepted().unwrap();
    let original = receipt.originating_failure().unwrap();
    let error = crate::execution_test_support::find_source::<DeliveryError>(original).unwrap();
    assert!(Arc::ptr_eq(&error.0, &body.upgrade().unwrap()));
    drop(kernel);
    run.stop();
    run.host.fail_preparation.store(true, Ordering::SeqCst);
    run.host.prepare.release();
    run.join(0).await;
    assert!(body.upgrade().is_some());
    drop(receipt);
    assert!(body.upgrade().is_none());
}
