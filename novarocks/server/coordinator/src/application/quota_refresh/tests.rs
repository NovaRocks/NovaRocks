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

//! Pause the private sampling boundary on the same single thread as deadlines.

use super::super::workload_progress::WorkloadJob;
use super::{Step, run};
use novarocks_coordination_runtime::CoordinationExecutor;
use novarocks_query::cancellation::deadlines::StatementService;
use novarocks_query::statement_usage::StatementUsageWriter;
use novarocks_query_admission::{AdmissionError, CancellationReason, StatementScheduling};
use tokio::time::{Duration, Instant, advance, timeout};

#[tokio::test(start_paused = true)]
async fn slow_refresh_leaves_deadlines_live_and_delays_from_completion() {
    let runtime = CoordinationExecutor::for_test(tokio::runtime::Handle::current());
    let (dispatch, receiver) = WorkloadJob::channel();
    let service =
        StatementService::new(crate::workload::original_owner_test_workload(), dispatch).unwrap();
    let mut deadlines = WorkloadJob::start_deadlines(&runtime, service.clone(), receiver);
    service.admission.open();
    let running = service.statement(None);
    let waiting = service.statement(None);
    let usage = StatementUsageWriter::new();
    running
        .submit(
            StatementScheduling::for_default_group(),
            None,
            usage.reader(),
        )
        .unwrap()
        .await
        .unwrap();
    let claim = waiting
        .submit(
            StatementScheduling::for_default_group(),
            None,
            StatementUsageWriter::new().reader(),
        )
        .unwrap();

    let (gate, mut rounds) = tokio::sync::mpsc::unbounded_channel();
    let start = Instant::now();
    let mut refresh = WorkloadJob::spawn(&runtime, |stop| {
        run(
            service.admission.clone(),
            stop,
            None,
            Default::default(),
            Some(gate),
        )
    });
    let first = rounds.recv().await.unwrap();
    assert_eq!(Instant::now(), start);
    let due = service.statement(Some(start + Duration::from_millis(25)));
    let view = due.cancellation();
    // Observe the signal directly: asking for reason() would expire it here.
    timeout(Duration::from_millis(50), view.stop_token().stopped())
        .await
        .unwrap();
    assert_eq!(
        view.decision().unwrap().0,
        CancellationReason::DeadlineExceeded
    );
    advance(Duration::from_millis(500)).await;
    tokio::task::yield_now().await;
    assert!(rounds.is_empty());

    usage.add(1_000_000, 1);
    let released = Instant::now();
    first.send(Step::Resume).unwrap();
    tokio::task::yield_now().await;
    advance(Duration::from_millis(99)).await;
    tokio::task::yield_now().await;
    assert!(rounds.is_empty());
    let second = timeout(Duration::from_millis(5), rounds.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(released.elapsed() >= Duration::from_millis(100));

    // A snapshot already holds the original running reader. Closing the
    // tree must still withdraw the waiter and permit the running return.
    service.admission.close();
    assert!(matches!(claim.await, Err(AdmissionError::Closed)));
    assert_eq!(service.admission.snapshot().admitted_queries, 1);
    assert!(running.settle());
    second.send(Step::Resume).unwrap();
    tokio::task::yield_now().await;
    let stopping = Instant::now();
    refresh.shutdown().await.unwrap();
    assert_eq!(Instant::now(), stopping);
    assert!(rounds.recv().await.is_none());
    assert!(waiting.place().observation().granted_at().is_none());
    assert_eq!(service.admission.snapshot().admitted_queries, 0);
    assert_eq!(service.admission.snapshot().queued_queries, 0);
    deadlines.shutdown().await.unwrap();
}
