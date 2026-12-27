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

use std::{
    future::Future,
    num::NonZeroU32,
    pin::pin,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures::{FutureExt, poll};
use novarocks_config_value::parse_duration;
use novarocks_coordination::{
    WorkerTopologyError, WorkerTopologyPort, WorkerTopologyService, WorkerTopologySnapshot,
    WorkerTopologyValidationError,
};
use novarocks_query::{
    cancellation::{QueryCancellationReason, QueryCancellationSource},
    session_error::{QueryServiceError, QueryServiceErrorKind},
    statement_workers::{
        StatementWorkers, WorkerRequirement, WorkerWaitError, WorkerWaitPolicy,
        testkit::TestWorkerTopology,
    },
};
use tokio::{sync::watch, time::Instant};

fn workers(count: u32) -> NonZeroU32 {
    NonZeroU32::new(count).unwrap()
}

fn policy(required: u32, max_wait: &str) -> WorkerWaitPolicy {
    WorkerWaitPolicy::new(workers(required), parse_duration(max_wait).unwrap()).unwrap()
}

fn statement(topology: WorkerTopologyService, policy: WorkerWaitPolicy) -> StatementWorkers {
    StatementWorkers::new(
        topology,
        policy,
        None,
        QueryCancellationSource::new().view(),
    )
}

fn insufficient(max_wait: &str, required: u32, active: u32) -> WorkerWaitError {
    WorkerWaitError::Insufficient {
        max_wait: max_wait.into(),
        required: workers(required),
        active,
    }
}

/// The result, and how far the paused clock moved to reach it.
async fn timed<T>(future: impl Future<Output = T>) -> (T, Duration) {
    let started = Instant::now();
    let value = future.await;
    (value, started.elapsed())
}

#[tokio::test(start_paused = true)]
async fn enough_workers_settle_the_statement_with_one_read() {
    let topology = TestWorkerTopology::new(3);
    let wait = statement(topology.clone(), policy(3, "5m"));
    assert_eq!(
        wait.ready(WorkerRequirement::Configured).now_or_never(),
        Some(Ok(workers(3)))
    );
    assert_eq!(topology.reads(), 1);

    topology.set_active(0);
    for need in [WorkerRequirement::Configured, WorkerRequirement::One] {
        assert_eq!(wait.ready(need).now_or_never(), Some(Ok(workers(3))));
    }
    assert_eq!(topology.reads(), 1);
}

/// Adds one worker right after the subscription or right after the first read.
struct JoinsOnce {
    inner: Arc<TestWorkerTopology>,
    after_subscription: bool,
    joined: Mutex<bool>,
}

impl JoinsOnce {
    fn join(&self) {
        if !std::mem::replace(&mut *self.joined.lock().unwrap(), true) {
            self.inner.set_active(1);
        }
    }
}

impl WorkerTopologyPort for JoinsOnce {
    fn snapshot(&self) -> Result<WorkerTopologySnapshot, WorkerTopologyError> {
        let before = self.inner.snapshot();
        self.join();
        before
    }

    fn subscribe_changes(&self) -> watch::Receiver<u64> {
        let changes = self.inner.subscribe_changes();
        if self.after_subscription {
            self.join();
        }
        changes
    }

    fn validate_snapshot(
        &self,
        expected: &WorkerTopologySnapshot,
    ) -> Result<(), WorkerTopologyValidationError> {
        self.inner.validate_snapshot(expected)
    }
}

#[tokio::test(start_paused = true)]
async fn a_worker_joining_around_the_first_read_is_not_missed() {
    for after_subscription in [true, false] {
        let topology = Arc::new(JoinsOnce {
            inner: TestWorkerTopology::new(0),
            after_subscription,
            joined: Mutex::new(false),
        });
        let wait = statement(topology, WorkerWaitPolicy::default());
        assert_eq!(
            timed(wait.ready(WorkerRequirement::Configured)).await,
            (Ok(workers(1)), Duration::ZERO),
            "after_subscription={after_subscription}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn only_the_current_number_of_workers_counts() {
    let topology = TestWorkerTopology::new(0);
    let wait = statement(topology.clone(), policy(3, "5m"));
    let mut ready = pin!(wait.ready(WorkerRequirement::Configured));
    for active in [1, 2, 1] {
        topology.set_active(active);
        assert!(poll!(ready.as_mut()).is_pending(), "active={active}");
    }
    topology.set_active(3);
    assert_eq!(ready.await, Ok(workers(3)));
}

#[tokio::test(start_paused = true)]
async fn each_stop_reports_its_own_error_in_a_fixed_order() {
    const FIRST: Duration = Duration::from_secs(10);
    let cancelled = WorkerWaitError::Cancelled(QueryCancellationReason::ClientCancelRequested);
    for (cancel, deadline, max_wait, expected) in [
        (true, 20, "20s", cancelled.clone()),
        (false, 10, "20s", WorkerWaitError::StatementDeadline),
        (false, 20, "10s", insufficient("10.00s", 1, 0)),
        (true, 10, "10s", cancelled),
        (false, 10, "10s", WorkerWaitError::StatementDeadline),
    ] {
        let cancellation = QueryCancellationSource::new();
        let wait = StatementWorkers::new(
            TestWorkerTopology::new(0),
            policy(1, max_wait),
            Some((Instant::now() + Duration::from_secs(deadline)).into_std()),
            cancellation.view(),
        );
        let mut ready = pin!(wait.ready(WorkerRequirement::Configured));
        assert!(poll!(ready.as_mut()).is_pending());
        tokio::time::advance(FIRST - Duration::from_millis(1)).await;
        assert!(poll!(ready.as_mut()).is_pending(), "{expected:?}");
        tokio::time::advance(Duration::from_millis(1)).await;
        if cancel {
            cancellation.request(QueryCancellationReason::ClientCancelRequested);
        }
        assert_eq!(timed(ready).await, (Err(expected), Duration::ZERO));
    }
}

#[tokio::test(start_paused = true)]
async fn a_zero_wait_only_accepts_the_present_workers_and_keeps_no_failure() {
    let topology = TestWorkerTopology::new(1);
    let wait = statement(topology.clone(), policy(2, "0s"));
    assert_eq!(
        wait.ready(WorkerRequirement::Configured).now_or_never(),
        Some(Err(insufficient("0.00s", 2, 1)))
    );
    topology.set_active(2);
    assert_eq!(
        wait.ready(WorkerRequirement::Configured).now_or_never(),
        Some(Ok(workers(2)))
    );
}

#[tokio::test(start_paused = true)]
async fn topology_failures_keep_their_original_error() {
    let unavailable = WorkerTopologyError::Unavailable {
        message: "registry stopped".into(),
    };
    for (fail, expected, kind, message) in [
        (
            true,
            WorkerWaitError::Topology(unavailable.clone()),
            QueryServiceErrorKind::Internal,
            "backend topology is unavailable: registry stopped",
        ),
        (
            false,
            WorkerWaitError::TopologyChangesClosed,
            QueryServiceErrorKind::Unavailable,
            "backend topology change stream closed while waiting for active workers",
        ),
    ] {
        let topology = TestWorkerTopology::new(0);
        let wait = statement(topology.clone(), WorkerWaitPolicy::default());
        let mut ready = pin!(wait.ready(WorkerRequirement::Configured));
        assert!(poll!(ready.as_mut()).is_pending());
        if fail {
            topology.fail(unavailable.clone());
        } else {
            topology.close_changes();
        }
        let (result, elapsed) = timed(ready).await;
        assert_eq!((&result, elapsed), (&Err(expected), Duration::ZERO));
        let error = QueryServiceError::from(result.unwrap_err());
        assert_eq!(error.kind(), kind);
        assert_eq!(error.to_string(), message);
        assert!(error.execution_failure().is_none());
    }
}

#[tokio::test(start_paused = true)]
async fn insufficient_workers_carry_the_trino_message() {
    let wait = statement(TestWorkerTopology::new(0), WorkerWaitPolicy::default());
    let (result, elapsed) = timed(wait.ready(WorkerRequirement::Configured)).await;
    assert_eq!(elapsed, Duration::from_mins(5));
    let error = QueryServiceError::from(result.unwrap_err());
    let failure = error.execution_failure().unwrap();
    assert!(failure.is_insufficient_workers());
    assert_eq!(
        failure.detail().as_str(),
        "Insufficient active worker nodes. Waited 5.00m for at least 1 workers, but only 0 workers are active"
    );
}

#[tokio::test(start_paused = true)]
async fn concurrent_callers_share_the_start_of_one_wait() {
    let wait = statement(TestWorkerTopology::new(0), policy(1, "5m"));
    let mut first = pin!(wait.ready(WorkerRequirement::Configured));
    assert!(poll!(first.as_mut()).is_pending());
    tokio::time::advance(Duration::from_mins(2)).await;
    let ((first, second), elapsed) =
        timed(async { tokio::join!(first, wait.ready(WorkerRequirement::Configured)) }).await;
    assert_eq!(first, Err(insufficient("5.00m", 1, 0)));
    assert_eq!(second, first);
    assert_eq!(elapsed, Duration::from_mins(3));
}

#[tokio::test(start_paused = true)]
async fn one_caller_neither_blocks_nor_abandons_another() {
    let topology = TestWorkerTopology::new(0);
    let wait = statement(topology.clone(), policy(3, "5m"));
    let mut configured = pin!(wait.ready(WorkerRequirement::Configured));
    assert!(poll!(configured.as_mut()).is_pending());
    {
        let mut dropped = pin!(wait.ready(WorkerRequirement::Configured));
        assert!(poll!(dropped.as_mut()).is_pending());
    }
    assert!(poll!(configured.as_mut()).is_pending());

    topology.set_active(1);
    assert!(poll!(configured.as_mut()).is_pending());
    assert_eq!(
        wait.ready(WorkerRequirement::One).now_or_never(),
        Some(Ok(workers(1)))
    );
    // The statement waits once: its first sufficient count settles everyone.
    assert_eq!(timed(configured).await, (Ok(workers(1)), Duration::ZERO));
}

#[test]
fn the_current_count_never_waits() {
    let topology = TestWorkerTopology::new(0);
    let wait = statement(topology.clone(), policy(3, "5m"));
    assert_eq!(wait.current(), Ok(None));
    topology.set_active(2);
    assert_eq!(wait.current(), Ok(Some(workers(2))));
    let error = WorkerTopologyError::RevisionExhausted;
    topology.fail(error.clone());
    assert_eq!(wait.current(), Err(error));
}

/// Records the message of every event on this thread.
#[derive(Clone, Default)]
struct Messages(Arc<Mutex<Vec<String>>>);

impl tracing::Subscriber for Messages {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target().starts_with("novarocks_query")
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Message<'a>(&'a Messages);
        impl tracing::field::Visit for Message<'_> {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0.0.lock().unwrap().push(format!("{value:?}"));
                }
            }
        }
        event.record(&mut Message(self));
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

#[tokio::test(start_paused = true)]
async fn a_statement_logs_one_start_and_one_end_only_when_it_waits() {
    let messages = Messages::default();
    let _recording = tracing::subscriber::set_default(messages.clone());
    let topology = TestWorkerTopology::new(1);
    let at_once = statement(topology.clone(), policy(1, "5m"));
    at_once.ready(WorkerRequirement::Configured).await.unwrap();
    assert!(messages.0.lock().unwrap().is_empty());

    let wait = statement(topology.clone(), policy(2, "5m"));
    let (first, second, ()) = tokio::join!(
        wait.ready(WorkerRequirement::Configured),
        wait.ready(WorkerRequirement::Configured),
        async {
            tokio::time::sleep(Duration::from_secs(7)).await;
            topology.set_active(2);
        }
    );
    assert_eq!((first, second), (Ok(workers(2)), Ok(workers(2))));
    assert_eq!(
        *messages.0.lock().unwrap(),
        [
            format!(
                "{} query_id=none required=2 active=1 max_wait=5.00m",
                novarocks_observation_markers::STATEMENT_WORKER_WAIT_STARTED
            ),
            "Statement worker wait ended query_id=none required=2 active=2 waited_ms=7000 sufficient=true"
                .into(),
        ]
    );
}
