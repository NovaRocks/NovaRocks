// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::task::Waker;

use novarocks_coordination_runtime::{CoordinationExecutor, JobExecutor, JobScope};
use novarocks_query::cancellation::deadlines::StatementService;
use novarocks_resource_api::stop::{StopSource, StopToken};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::task::{JoinError, JoinHandle};

/// A bounded error marker. The original JoinError stays in its supervisor.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct CoordinatorWorkloadProgressFailed;

/// Callbacks delivered at once. The second slot keeps one slow callback from
/// stranding all other waiters. A burst of deadlines needs no more: callbacks
/// only wake their waiters, and every slot can add blocking threads.
const NOTIFICATION_SLOTS: usize = 2;

/// A late stop request must not turn an earlier return into a clean exit.
pub(super) enum ProgressExit {
    Stopped,
    Unexpected,
}

enum Failure {
    UnexpectedExit,
    Join(JoinError),
}

/// Both progress services keep the original join until it actually returns.
/// A retained failure is a diagnostic, never a reason to poll that join again.
pub(super) struct WorkloadJob {
    worker: Option<JoinHandle<ProgressExit>>,
    failure: Option<Failure>,
    stop: StopSource,
}

impl WorkloadJob {
    pub(super) fn spawn<F>(
        runtime: &CoordinationExecutor,
        work: impl FnOnce(StopToken) -> F,
    ) -> Self
    where
        F: Future<Output = ProgressExit> + Send + 'static,
    {
        let stop = StopSource::new();
        Self {
            worker: Some(runtime.spawn_supervisor(work(stop.view()))),
            failure: None,
            stop,
        }
    }

    pub(super) fn channel() -> (
        impl Fn(Waker) + Send + Sync + 'static,
        UnboundedReceiver<Waker>,
    ) {
        let (sender, receiver) = unbounded_channel();
        (
            move |wake| {
                if let Err(refused) = sender.send(wake) {
                    // Only a producer handed off beyond role shutdown can arrive
                    // here. It retains responsibility for its own notification.
                    deliver(refused.0);
                }
            },
            receiver,
        )
    }

    pub(super) fn start_deadlines(
        runtime: &CoordinationExecutor,
        deadlines: StatementService,
        notifications: UnboundedReceiver<Waker>,
    ) -> Self {
        Self::spawn(runtime, |stopped| {
            run_original_progress(
                deadlines,
                stopped,
                runtime.jobs().clone(),
                NOTIFICATION_SLOTS,
                notifications,
            )
        })
    }

    pub(super) fn has_exited(&self) -> bool {
        self.worker.as_ref().is_none_or(JoinHandle::is_finished)
    }

    pub(super) fn join_pending(&self) -> bool {
        self.worker.is_some()
    }

    pub(super) fn original_failure(&self) -> Option<&JoinError> {
        match &self.failure {
            Some(Failure::Join(error)) => Some(error),
            _ => None,
        }
    }

    pub(super) fn request_stop(&self) {
        self.stop.request_stop();
    }

    /// A canceled borrowed await leaves the very same join for the next pass.
    pub(super) async fn join(&mut self) -> Result<(), CoordinatorWorkloadProgressFailed> {
        let Some(worker) = &mut self.worker else {
            return Ok(());
        };
        let result = worker.await;
        self.worker.take();
        self.failure = match result {
            Ok(ProgressExit::Stopped) => return Ok(()),
            Ok(ProgressExit::Unexpected) => Some(Failure::UnexpectedExit),
            Err(error) => Some(Failure::Join(error)),
        };
        Err(CoordinatorWorkloadProgressFailed)
    }

    pub(super) async fn shutdown(&mut self) -> Result<(), CoordinatorWorkloadProgressFailed> {
        self.request_stop();
        self.join().await
    }

    pub(super) fn abort_for_process_exit(&self) {
        self.request_stop();
        if let Some(worker) = &self.worker {
            worker.abort();
        }
    }
}

impl Drop for WorkloadJob {
    fn drop(&mut self) {
        // Neither an abort nor a lost owner proves supervisor exit. Keep the
        // original handle and opaque panic payload at the process boundary.
        std::mem::forget(self.worker.take());
        std::mem::forget(self.failure.take());
    }
}

fn deliver(wake: Waker) {
    if let Err(panic) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| wake.wake())) {
        tracing::error!("Statement notification callback panicked");
        drop(panic);
    }
}

async fn run_original_progress(
    deadlines: StatementService,
    stopped: StopToken,
    executor: JobExecutor,
    parallelism: usize,
    mut notifications: UnboundedReceiver<Waker>,
) -> ProgressExit {
    let mut jobs: JobScope<(), ()> = JobScope::new(|_| {
        novarocks_process_stop::stop(
            novarocks_process_stop::Category::SharedCorruption,
            "statement_notifications",
            "lost the statement notification supervisor",
        )
    });
    let clock = deadlines.run_deadlines(stopped);
    tokio::pin!(clock);
    let mut draining = false;
    loop {
        // Keep a burst of cancellations in the receiver. Submitting the
        // entire burst to Tokio's blocking pool can grow a thread per wake.
        tokio::select! {
            _ = &mut clock, if !draining => {
                draining = true;
                notifications.close();
            }
            wake = notifications.recv(), if jobs.len() < parallelism => {
                let Some(wake) = wake else { break };
                dispatch(&mut jobs, &executor, wake);
            }
            Some(((), result)) = jobs.next(), if !jobs.is_empty() => observe(result),
        }
    }
    while let Some(((), result)) = jobs.next().await {
        observe(result);
    }
    if draining {
        ProgressExit::Stopped
    } else {
        ProgressExit::Unexpected
    }
}

fn observe(result: Result<(), JoinError>) {
    if let Err(error) = result {
        tracing::error!(%error, "Statement notification job did not return");
    }
}

fn dispatch(jobs: &mut JobScope<(), ()>, executor: &JobExecutor, wake: Waker) {
    // This scope stays open until the receiver has been drained. A callback
    // must never run on the deadline driver, even during shutdown.
    assert!(
        jobs.spawn_blocking(executor, (), move || deliver(wake))
            .is_ok()
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures::recipe::HoldGate;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Wake;
    use std::time::Duration;
    use tokio::sync::Notify;

    struct Callback<F>(F);
    impl<F: Fn() + Send + Sync> Wake for Callback<F> {
        fn wake(self: Arc<Self>) {
            (self.0)();
        }
    }

    fn callback(f: impl Fn() + Send + Sync + 'static) -> Waker {
        Arc::new(Callback(f)).into()
    }

    #[tokio::test]
    async fn one_blocked_notification_leaves_progress_and_shutdown_drains_the_tail() {
        let runtime = CoordinationExecutor::for_test(tokio::runtime::Handle::current());
        let (dispatch, receiver) = WorkloadJob::channel();
        let send = Arc::new(dispatch);
        let sender = send.clone();
        let service = StatementService::new(
            crate::workload::original_owner_test_workload(),
            move |wake| sender(wake),
        )
        .unwrap();
        let mut supervisor = WorkloadJob::start_deadlines(&runtime, service, receiver);
        let gate = Arc::new(HoldGate::default());
        let release = gate.release_guard();
        let entered = Arc::new(Notify::new());
        let ready = entered.clone();
        send(callback(move || {
            ready.notify_one();
            gate.wait();
        }));
        let wait = Duration::from_secs(5);
        tokio::time::timeout(wait, entered.notified())
            .await
            .unwrap();

        let progress = Arc::new(Notify::new());
        let next = progress.clone();
        send(callback(|| panic!("notification failed")));
        send(callback(move || next.notify_one()));
        tokio::time::timeout(wait, progress.notified())
            .await
            .unwrap();

        let delivered = Arc::new(AtomicUsize::new(0));
        for _ in 0..16 {
            let count = delivered.clone();
            send(callback(move || {
                count.fetch_add(1, Ordering::Relaxed);
            }));
        }
        drop(release);
        tokio::time::timeout(wait, supervisor.shutdown())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(delivered.load(Ordering::Relaxed), 16);
    }
}
