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

//! How accepted progress alone moves a round that has nothing in flight.
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::task::{Context, Poll};

use super::*;
use crate::task_execution::blocking_io::tests::until;
use crate::wake::CountingWake;

/// A source that never has data ready and counts how it is used.
struct QuietSource {
    polls: Arc<AtomicUsize>,
    closes: Arc<AtomicUsize>,
}

impl ConnectorSplitSource for QuietSource {
    fn next_batch(
        &mut self,
        _: usize,
        _: &ConnectorReadDynamicFilterSnapshot,
    ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
        panic!("drive the pending-capable enumeration")
    }

    fn poll_next_batch(
        &mut self,
        _: &mut Context<'_>,
        _: usize,
        _: &ConnectorReadDynamicFilterSnapshot,
    ) -> Poll<Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError>> {
        self.polls.fetch_add(1, Ordering::SeqCst);
        Poll::Pending
    }

    fn is_finished(&self) -> bool {
        false
    }

    fn close(&mut self) -> Result<(), ConnectorError> {
        self.closes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// Installed targets whose scan queues all close on request.
#[derive(Default)]
struct ClosingQueues {
    closed: AtomicBool,
    inner: AcknowledgedSplitUpdates,
}

impl TaskUpdateTransport for ClosingQueues {
    fn progress(
        &self,
        target: &AssignmentTarget,
        node: i32,
    ) -> Option<crate::query_execution::split_assignment::TargetProgress> {
        let mut progress = self.inner.progress(target, node)?;
        Arc::make_mut(&mut progress.queues)[0].closed = self.closed.load(Ordering::SeqCst);
        Some(progress)
    }

    fn begin(
        &self,
        execution: QueryExecutionId,
        target: &AssignmentTarget,
        request: &Arc<SplitUpdateSource>,
    ) -> Result<TaskUpdateTicket, TaskUpdateTransportError> {
        self.inner.begin(execution, target, request)
    }

    fn poll(
        &self,
        ticket: TaskUpdateTicket,
        stop: &RoundSplitAssignmentStop,
    ) -> Option<Result<TaskUpdateOutcome, TaskUpdateTransportError>> {
        self.inner.poll(ticket, stop)
    }
}

/// The installed pump over one scan and three targets.
struct PumpBench {
    guard: SplitAssignmentSourceGuard,
    component: Option<SplitAssignmentPump>,
    data_runtime: CoordinatorDataRuntime,
    runtime: tokio::runtime::Runtime,
}

impl PumpBench {
    fn new(
        source: Box<dyn ConnectorSplitSource>,
        encoder: Arc<dyn novarocks_connector_api::connector::ConnectorReadWireEncoder>,
        transport: Arc<dyn TaskUpdateTransport>,
    ) -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let data_runtime = CoordinatorDataRuntime::new(runtime.handle().clone());
        let execution =
            QueryExecutionId::new(QueryId::new(17, 19), AttemptId::new(1).unwrap()).unwrap();
        let scan = ScanNodeKey::new(FragmentId::from(1u32), 7);
        let source = crate::fixtures::splits::round_source(execution, scan, source, encoder);
        let targets = (0..3)
            .map(|worker_index| AssignmentTarget {
                worker_index,
                task_key: novarocks_cluster_types::UniqueId::new(17, 20 + worker_index as i64),
            })
            .collect();
        let plan = RoundSplitAssignmentPlan::new(
            BTreeMap::from([(scan, targets)]),
            vec![source],
            Duration::ZERO,
            data_runtime.connector_blocking_io().clone(),
        );
        let mut component = None;
        let guard = SplitAssignmentSourceGuard::install(
            &mut component,
            execution,
            plan,
            transport,
            data_runtime.clone(),
            Arc::new(CountingWake::default()),
        )
        .unwrap();
        Self {
            guard,
            component,
            data_runtime,
            runtime,
        }
    }

    /// Advances until `reached` holds and a further turn does nothing.
    fn rest(&mut self, reached: impl Fn() -> bool) {
        let pump = self.component.as_mut().unwrap();
        until(|| pump.advance().unwrap() == 0 && !pump.enumeration_in_flight && reached());
        assert_eq!(pump.advance().unwrap(), 0);
    }

    fn finish(mut self) {
        let pump = self.component.as_mut().unwrap();
        until(|| {
            pump.advance().unwrap();
            pump.is_closed()
        });
        assert!(self.guard.failure().is_none());
        drop(self.guard);
        drop(self.component);
        self.runtime
            .block_on(
                self.data_runtime
                    .shutdown_connector_io_until(Instant::now() + Duration::from_secs(5)),
            )
            .unwrap();
    }
}

#[test]
fn a_quiet_source_closes_once_when_no_target_needs_it_any_more() {
    let polls = Arc::new(AtomicUsize::new(0));
    let closes = Arc::new(AtomicUsize::new(0));
    let transport = Arc::new(ClosingQueues::default());
    let source = QuietSource {
        polls: polls.clone(),
        closes: closes.clone(),
    };
    let mut bench = PumpBench::new(
        Box::new(source),
        Arc::new(CleanupTestEncoder),
        transport.clone(),
    );
    // The source stays pending and nothing is in flight, so turns do no work.
    bench.rest(|| polls.load(Ordering::SeqCst) == 1);
    assert!(!bench.guard.is_finished());

    transport.closed.store(true, Ordering::SeqCst);
    bench.finish();
    assert_eq!(polls.load(Ordering::SeqCst), 1);
    assert_eq!(closes.load(Ordering::SeqCst), 1);
    assert!(transport.inner.requests.lock().unwrap().is_empty());
}

#[test]
fn progress_after_every_receipt_places_what_full_windows_held_back() {
    use crate::fixtures::splits::{Batches, Port, STANDARD, Splits};
    let splits = Splits::new(8);
    let port = Port::installed(3, &[7], 64 << 20);
    let (fetches, closes) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let source = Batches {
        batches: [(1..=5).map(|id| splits.split(256 * STANDARD, id)).collect()].into(),
        fetches: fetches.clone(),
        closes: closes.clone(),
    };
    let mut bench = PumpBench::new(Box::new(source), splits.encoder(), port.clone());
    let received = || {
        (0..3)
            .map(|t| port.received(t, 7).len())
            .collect::<Vec<_>>()
    };
    bench.rest(|| received() == [1, 1, 1]);
    assert!(!bench.guard.is_finished());

    // Nothing is in flight any more. Only a dequeue can move the rest.
    port.dequeue(2, 7, 1);
    bench.rest(|| received() == [1, 1, 2]);
    assert!((0..3).all(|t| port.sent(t).iter().all(|sent| !sent.sealed)));

    port.dequeue(0, 7, 1);
    bench.finish();
    assert_eq!(received(), [2, 1, 2]);
    // Every target got its own seal, the full ones included.
    assert!((0..3).all(|t| port.sent(t).last().unwrap().sealed));
    assert_eq!(fetches.load(Ordering::SeqCst), 1);
    assert_eq!(closes.load(Ordering::SeqCst), 1);
}
