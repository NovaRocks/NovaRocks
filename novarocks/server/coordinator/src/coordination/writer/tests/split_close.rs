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

//! When a source closes, who waits for it and what its errors decide.

use super::split_bench::Bench;
use super::*;
use crate::fixtures::{
    events::Capture,
    recipe::ReadCloseGate,
    splits::{CloseResult, PRIVATE_TEXT, ScriptedSource, Splits, Turn, sent},
};
use novarocks_attempt::port_projection::project_failure;
use novarocks_coordination_types::{AttemptFailureClass, QueryFailureReason};
use novarocks_execution_types::failure::FailureProjection;
use std::time::{Duration, Instant};

/// The failure the query would report, with its cause resolved.
fn reported(bench: &Bench) -> novarocks_coordination_types::ExecutionFailure {
    let failure = bench.failure().expect("the attempt failed");
    project_failure(failure, &mut |original| {
        bench.causes.get(&original).cloned()
    })
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_last_batch_leaves_only_after_its_source_closed() {
    for count in [0, 2] {
        let splits = Splits::new(8);
        let gate = Arc::new(ReadCloseGate::default());
        let _release = gate.release_guard();
        let last = (1..=count).map(|id| splits.split(100, id)).collect();
        let mut held = ScriptedSource::new([Turn::Last(last)]);
        held.close_gate = Some(gate.clone());
        // Another scan of the same Task is not held back by that close.
        let other = ScriptedSource::new([
            Turn::Batch(vec![splits.split(100, 9)]),
            Turn::Last(Vec::new()),
        ]);
        let log = held.log();
        let mut bench = Bench::open(&[(1, &[7, 8])], &splits, vec![(0, 7, held), (0, 8, other)]);
        bench.install_all();
        let task = bench.stages[0][0];
        bench
            .until(|bench| gate.entered() && bench.sent_to(task).last().is_some_and(|s| s.sealed))
            .await;
        for _ in 0..3 {
            bench.step();
        }
        assert!(bench.sent.iter().all(|(_, sent)| sent.node == 8));

        gate.release();
        bench.until_closed().await;
        assert_eq!(log.counts(), (1, 1, 1));
        let ids: Vec<u64> = (1..=count).collect();
        assert_eq!(
            bench.sent_to(task).last().unwrap(),
            &sent(7, &ids, &ids, true)
        );
        assert!(bench.failure().is_none());
        bench.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_close_that_fails_after_the_last_batch_fails_the_query_without_that_batch() {
    for close in [CloseResult::Fail, CloseResult::Panic] {
        let splits = Splits::new(8);
        let mut source = ScriptedSource::new([Turn::Last(vec![splits.split(100, 1)])]);
        source.close = close;
        let log = source.log();
        let mut bench = Bench::open(&[(1, &[7])], &splits, vec![(0, 7, source)]);
        bench.install_all();
        bench.until_closed().await;
        assert_eq!(log.counts(), (1, 1, 1));
        assert!(bench.sent.is_empty());
        assert_eq!(bench.causes.len(), 1);
        let reported = reported(&bench);
        assert!(!reported.error().message().contains(PRIVATE_TEXT));
        let detail = reported.input().detail();
        assert_eq!(
            detail.as_str(),
            match close {
                CloseResult::Panic => "the connector split source close hook panicked",
                _ => "closing the connector split source failed",
            }
        );
        bench.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_fetch_is_reported_before_its_source_closes_and_stays_the_cause() {
    for close in [CloseResult::Closed, CloseResult::Fail] {
        let splits = Splits::new(8);
        let gate = Arc::new(ReadCloseGate::default());
        let _release = gate.release_guard();
        let mut source = ScriptedSource::new([Turn::Fail]);
        source.close = close;
        source.close_gate = Some(gate.clone());
        let log = source.log();
        let mut bench = Bench::open(&[(1, &[7])], &splits, vec![(0, 7, source)]);
        bench.install_all();
        bench
            .until(|bench| gate.entered() && bench.failure().is_some())
            .await;
        let before = bench.failure().cloned();
        assert_eq!((log.counts(), bench.causes.len()), ((1, 1, 0), 1));
        {
            let reported = reported(&bench);
            assert_eq!(reported.class(), AttemptFailureClass::ResourceGovernance);
            assert_eq!(
                reported.input().detail().as_str(),
                "enumerating the connector split source failed"
            );
            assert!(!reported.error().message().contains(PRIVATE_TEXT));
        }

        gate.release();
        bench.until_closed().await;
        assert_eq!(log.counts(), (1, 1, 1));
        assert_eq!((bench.failure().cloned(), bench.causes.len()), (before, 1));
        assert!(bench.published().unwrap().is_some());
        bench.shutdown().await;
    }
}

/// `LIMIT` ends here: the scan's queues close while the source has nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_source_no_task_needs_closes_once_whatever_that_close_returns() {
    for close in [CloseResult::Closed, CloseResult::Fail, CloseResult::Panic] {
        let events = Capture::default();
        let _events = tracing::subscriber::set_default(events.clone());
        let splits = Splits::new(8);
        let mut source = ScriptedSource::new([Turn::NotReady(None)]);
        source.close = close;
        let log = source.log();
        let mut bench = Bench::open(&[(2, &[7])], &splits, vec![(0, 7, source)]);
        bench.install_all();
        bench
            .until(|bench| log.counts().0 == 1 && bench.jobs.split.is_empty())
            .await;
        let [first, second] = bench.stages[0][..] else {
            unreachable!()
        };
        bench.report(first, |queue| queue.closed = true);
        for _ in 0..3 {
            bench.step();
        }
        assert_eq!(log.counts(), (1, 0, 0));

        bench.report(second, |queue| queue.closed = true);
        bench.until_closed().await;
        assert_eq!(log.counts(), (1, 1, 1));
        assert!(bench.sent.is_empty());
        assert!(bench.failure().is_none() && bench.causes.is_empty());
        assert_eq!(
            events.warnings(),
            match close {
                CloseResult::Closed => vec![],
                _ => vec!["Closing a split source failed".to_owned()],
            }
        );
        bench.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fetch_error_for_a_scan_no_task_needs_leaves_the_query_alone() {
    let splits = Splits::new(8);
    let gate = Arc::new(ReadCloseGate::default());
    let _release = gate.release_guard();
    let source = ScriptedSource::new([Turn::Hold(gate.clone()), Turn::Fail]);
    let log = source.log();
    let mut bench = Bench::open(&[(1, &[7])], &splits, vec![(0, 7, source)]);
    bench.install_all();
    bench.until(|_| gate.entered()).await;
    let task = bench.stages[0][0];
    bench.report(task, |queue| queue.closed = true);
    bench.step();
    gate.release();
    bench.until_closed().await;
    assert_eq!(log.counts(), (1, 1, 1));
    assert!(bench.failure().is_none() && bench.causes.is_empty());
    bench.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_close_without_a_thread_only_warns_and_still_drops_its_source() {
    let events = Capture::default();
    let _events = tracing::subscriber::set_default(events.clone());
    let splits = Splits::new(8);
    let source = ScriptedSource::new([Turn::NotReady(None)]);
    let log = source.log();
    let mut bench = Bench::open(&[(1, &[7])], &splits, vec![(0, 7, source)]);
    bench.install_all();
    bench
        .until(|bench| log.counts().0 == 1 && bench.jobs.split.is_empty())
        .await;
    bench
        .data
        .shutdown_connector_io_until(Instant::now() + Duration::from_secs(5))
        .await
        .unwrap();
    let task = bench.stages[0][0];
    bench.report(task, |queue| queue.closed = true);
    bench.until_closed().await;
    assert_eq!(log.counts(), (1, 0, 1));
    assert_eq!(events.warnings(), ["Closing a split source failed"]);
    assert!(bench.failure().is_none());
    assert_eq!(bench.published(), Some(None));
    bench.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fetch_without_a_thread_fails_with_that_error_and_closes_its_source() {
    let splits = Splits::new(8);
    let source = ScriptedSource::new([Turn::Last(Vec::new())]);
    let log = source.log();
    let mut bench = Bench::open(&[(1, &[7])], &splits, vec![(0, 7, source)]);
    bench
        .data
        .connector_blocking_io()
        .executor_for_test()
        .fail_next_thread_spawn_for_test(std::io::Error::from_raw_os_error(35));
    bench.install_all();
    bench.until_closed().await;
    assert_eq!(log.counts(), (0, 1, 1));
    assert_eq!(
        reported(&bench).input().fact(),
        QueryFailureReason::ExecutorThreadSpawnFailed.failure_fact()
    );
    bench.shutdown().await;
}

/// Stopping closes every source, also one that never fetched or is waiting to
/// be woken, and only then hands over the counters.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_closes_every_source_before_the_counters_are_published() {
    for ran in [false, true] {
        let splits = Splits::new(8);
        let gate = Arc::new(ReadCloseGate::default());
        let _release = gate.release_guard();
        let mut held = ScriptedSource::new([Turn::NotReady(None)]);
        held.close_gate = Some(gate.clone());
        let other = ScriptedSource::new([Turn::NotReady(None)]);
        let (held_log, other_log) = (held.log(), other.log());
        let mut bench = Bench::open(&[(1, &[7, 8])], &splits, vec![(0, 7, held), (0, 8, other)]);
        if ran {
            bench.install_all();
            bench
                .until(|bench| {
                    held_log.counts().0 + other_log.counts().0 == 2 && bench.jobs.split.is_empty()
                })
                .await;
        }
        bench.cancel();
        bench
            .until(|bench| {
                gate.entered() && other_log.counts().2 == 1 && bench.jobs.split.len() == 1
            })
            .await;
        assert_eq!(bench.published(), None);
        gate.release();
        bench.until_closed().await;
        let fetched = usize::from(ran);
        assert_eq!(held_log.counts(), (fetched, 1, 1));
        assert_eq!(other_log.counts(), (fetched, 1, 1));
        assert_eq!(bench.published().unwrap().unwrap().splits_emitted, 2);
        assert!(bench.causes.is_empty());
        bench.shutdown().await;
    }
}
