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

use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::task::{Context, Poll};

use novarocks_coordination_runtime::{CoordinationExecutor, JobExecutor, JobScope};
use novarocks_query::cancellation::deadlines::StatementService;
use novarocks_resource_api::stop::{StopSource, StopToken};
use std::task::Waker;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::task::{JoinError, JoinHandle};
/// A bounded error marker. The original JoinError stays in its supervisor.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct CoordinatorWorkloadProgressFailed;

pub(super) struct CoordinatorWorkloadDeadlineSupervisor {
    worker: Option<JoinHandle<()>>,
    worker_failure: Option<JoinError>,
    stop: Option<StopSource>,
    shutdown_requested: bool,
    unexpected_exit: bool,
    shutdown_complete: bool,
}
impl CoordinatorWorkloadDeadlineSupervisor {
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

    pub(super) fn start(
        runtime: &CoordinationExecutor,
        deadlines: StatementService,
        notifications: UnboundedReceiver<Waker>,
    ) -> Self {
        let stop = StopSource::new();
        let stopped = stop.view();
        let mut owner = Self {
            worker: None,
            worker_failure: None,
            stop: Some(stop),
            shutdown_requested: false,
            unexpected_exit: false,
            shutdown_complete: false,
        };
        owner.worker = Some(runtime.spawn_supervisor(run_original_progress(
            deadlines,
            stopped,
            runtime.jobs().clone(),
            // Use the role's parallelism, with a second slot so one slow
            // callback cannot strand all other waiters on a single worker.
            runtime.worker_threads().max(2),
            notifications,
        )));
        owner
    }

    /// Pure observation of the SAME original join, suitable for the existing
    /// Host listener-health loop. It neither joins nor disposes the raw cause.
    pub(super) fn has_exited(&self) -> bool {
        self.worker_failure.is_some()
            || self.unexpected_exit
            || self.worker.as_ref().is_none_or(JoinHandle::is_finished)
    }

    /// Borrow the original opaque error. A formatted diagnostic is not its
    /// disposition and must not allow the aggregate to report clean shutdown.
    pub(super) fn original_failure(&self) -> Option<&JoinError> {
        self.worker_failure.as_ref()
    }

    /// The existing aggregate health poller also polls this original join.
    /// Ready(Ok) before requested shutdown is an unexpected service stop;
    /// Ready(Err) retains the exact original JoinError for original_failure().
    pub(super) fn poll_exit(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), CoordinatorWorkloadProgressFailed>> {
        if self.worker_failure.is_some() || self.unexpected_exit {
            return Poll::Ready(Err(CoordinatorWorkloadProgressFailed));
        }
        let Some(worker) = self.worker.as_mut() else {
            return Poll::Ready(Ok(()));
        };
        let outcome = match Pin::new(worker).poll(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(outcome) => outcome,
        };
        // Stabilize the original cause/status before releasing the completed
        // join and its runtime backing. The returned marker owns no payload.
        let result = match outcome {
            Ok(()) if self.shutdown_requested => Ok(()),
            Ok(()) => {
                self.unexpected_exit = true;
                Err(CoordinatorWorkloadProgressFailed)
            }
            Err(error) => {
                self.worker_failure = Some(error);
                Err(CoordinatorWorkloadProgressFailed)
            }
        };
        drop(self.worker.take());
        Poll::Ready(result)
    }

    /// Stop only after producers have exited or been handed off.
    /// Canceling this await keeps the original join in Self.
    pub(super) async fn shutdown(&mut self) -> Result<(), CoordinatorWorkloadProgressFailed> {
        if self.worker_failure.is_some() || self.unexpected_exit {
            return Err(CoordinatorWorkloadProgressFailed);
        }
        if self.shutdown_complete {
            return Ok(());
        }
        // A previously stopped worker is not made normal by a late shutdown.
        if !self.shutdown_requested && self.worker.as_ref().is_some_and(JoinHandle::is_finished) {
            let _ = poll_fn(|cx| self.poll_exit(cx)).await;
            return Err(CoordinatorWorkloadProgressFailed);
        }
        self.shutdown_requested = true;
        self.stop
            .as_ref()
            .expect("original stop owner")
            .request_stop();
        // poll_exit only takes the original handle after actual join. A
        // canceled borrowed await cannot mark shutdown complete or take it.
        poll_fn(|cx| self.poll_exit(cx)).await?;
        self.shutdown_complete = true;
        Ok(())
    }

    pub(super) fn abort_for_process_exit(&self) {
        self.stop
            .as_ref()
            .expect("original stop owner")
            .request_stop();
        if let Some(worker) = &self.worker {
            worker.abort();
        }
        // An abort request is not actual exit. Root Drop retains this custody.
    }
}
impl Drop for CoordinatorWorkloadDeadlineSupervisor {
    fn drop(&mut self) {
        if !self.shutdown_complete {
            // Illegal owner loss, not normal shutdown. Preserve the ORIGINAL
            // join and cause to process exit before any foreign
            // callback or destructor; do not abort-and-detach or close requests.
            std::mem::forget(self.worker.take());
            std::mem::forget(self.worker_failure.take());
            std::mem::forget(self.stop.take());
        }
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
) {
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
        let (dispatch, receiver) = CoordinatorWorkloadDeadlineSupervisor::channel();
        let send = Arc::new(dispatch);
        let sender = send.clone();
        let service = StatementService::new(
            crate::workload::original_owner_test_workload(),
            move |wake| sender(wake),
        )
        .unwrap();
        let mut supervisor =
            CoordinatorWorkloadDeadlineSupervisor::start(&runtime, service, receiver);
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
