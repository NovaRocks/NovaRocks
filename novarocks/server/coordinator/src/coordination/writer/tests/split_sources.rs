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

//! When one source may move, whatever the others are doing.

use super::split_bench::{Bench, Layout, StageLayout};
use super::*;
use crate::{
    fixtures::{
        recipe::ReadCloseGate,
        splits::{
            ScriptedSource, Splits, Turn, admit_empty_filter, awaited_feedback, filtered_source,
        },
    },
    rpc::data_runtime::CoordinatorDataRuntime,
};
use novarocks_attempt::{
    effect::OperationIntent,
    failure::AttemptFailure,
    input::{AckPayload, LocalDispatchResult, OperationReplyResult},
};
use novarocks_execution_types::{OperationOutcome, operation::OperationResult};
use std::time::Duration;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_fetch_keeps_its_source_to_one_job_and_no_other_source_waits() {
    // Both scans in one stage, then one scan in each of two stages.
    let layouts: [(&[StageLayout<'_>], (usize, i32)); 2] =
        [(&[(2, &[7, 8])], (0, 8)), (&[(1, &[7]), (1, &[8])], (1, 8))];
    for (stages, (stage, node)) in layouts {
        let splits = Splits::new(8);
        let gate = Arc::new(ReadCloseGate::default());
        let _release = gate.release_guard();
        let held = ScriptedSource::new([Turn::Hold(gate.clone()), Turn::Last(Vec::new())]);
        let free = ScriptedSource::new([
            Turn::Batch(vec![splits.split(100, 1)]),
            Turn::Batch(vec![splits.split(100, 2)]),
            Turn::Last(Vec::new()),
        ]);
        let (held_log, free_log) = (held.log(), free.log());
        let mut bench = Bench::open(stages, &splits, vec![(0, 7, held), (stage, node, free)]);
        bench.install_all();
        bench
            .until(|bench| {
                gate.entered() && free_log.counts() == (3, 1, 1) && bench.jobs.split.len() == 1
            })
            .await;
        let scan = bench.scan(0, 7);
        for _ in 0..3 {
            bench.step();
        }
        assert_eq!((held_log.counts(), bench.fetches(scan)), ((1, 0, 0), 1));

        gate.release();
        bench.until_closed().await;
        assert_eq!(held_log.counts(), (1, 1, 1));
        assert!(bench.failure().is_none());
        bench.shutdown().await;
    }
}

/// The connector may use its waker before or after the fetch returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_source_that_was_not_ready_is_asked_again_once_it_woke() {
    for wakes_early in [false, true] {
        let splits = Splits::new(8);
        let gate = Arc::new(ReadCloseGate::default());
        let _release = gate.release_guard();
        let quiet = ScriptedSource::new([
            Turn::NotReady(Some(gate.clone())),
            Turn::NotReady(None),
            Turn::Last(vec![splits.split(100, 1)]),
        ]);
        let other = ScriptedSource::new([Turn::Last(Vec::new())]);
        let (log, other_log) = (quiet.log(), other.log());
        let mut bench = Bench::open(&[(1, &[7, 8])], &splits, vec![(0, 7, quiet), (0, 8, other)]);
        bench.install_all();
        bench.until(|_| gate.entered()).await;
        let wake = |index: usize| log.wakers.lock().unwrap()[index].wake_by_ref();
        if wakes_early {
            wake(0);
            bench.step();
            gate.release();
        } else {
            gate.release();
            bench
                .until(|bench| bench.jobs.split.is_empty() && other_log.counts() == (1, 1, 1))
                .await;
            for _ in 0..3 {
                bench.step();
            }
            assert_eq!(log.counts().0, 1);
            wake(0);
        }
        bench
            .until(|bench| log.counts().0 == 2 && bench.jobs.split.is_empty())
            .await;
        // The first call's waker says nothing about the second one.
        wake(0);
        for _ in 0..3 {
            bench.step();
        }
        assert_eq!(log.counts().0, 2);
        wake(1);
        bench.until_closed().await;
        assert_eq!(log.counts(), (3, 1, 1));
        bench.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_first_fetch_waits_for_its_filter_or_the_deadline_and_never_polls() {
    let asked = Duration::from_secs(60);
    for (cap, admitted) in [
        (Duration::MAX, true),
        (Duration::MAX, false),
        (Duration::from_secs(5), false),
    ] {
        let splits = Splits::new(8);
        let layout = Layout::new(&[(1, &[7])]);
        let data = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
        let (scan, execution) = (layout.scan(0, 7), layout.execution());
        let publisher = layout.stages[0][0].worker_process_id();
        let feedback = awaited_feedback(execution, scan, publisher);
        let mut source = ScriptedSource::new([
            Turn::Batch(vec![splits.split(100, 1)]),
            Turn::Last(Vec::new()),
        ]);
        source.first_wait = asked;
        let log = source.log();
        let source = filtered_source(scan, Box::new(source), splits.encoder(), feedback.clone());
        let plan = layout.plan(vec![source], cap, &data);
        let mut bench = Bench::new(layout, data, plan);
        // Time spent before the attempt runs does not count.
        bench.script.now = bench.script.now.saturating_add(Duration::from_secs(7));
        bench.install_all();
        bench.step();
        let end = bench.script.now.saturating_add(asked.min(cap));
        assert_eq!(bench.splits.next_deadline(), Some(end));
        bench.script.now = bench
            .script
            .now
            .saturating_add(asked.min(cap) - Duration::from_millis(1));
        for _ in 0..3 {
            bench.step();
        }
        assert!(bench.started.is_empty());

        if admitted {
            admit_empty_filter(&feedback, execution, publisher);
            assert_eq!(bench.splits.open_inquiries().len(), 1);
            bench.answer(&feedback);
        } else {
            bench.script.now = end;
        }
        bench.until_closed().await;
        assert_eq!(bench.splits.next_deadline(), None);
        assert_eq!(log.counts(), (2, 1, 1));
        assert!(bench.failure().is_none());
        bench.shutdown().await;
    }
}

/// A replayed creation was refused after an unknown first answer, so the core
/// first asks which process it was talking to. The fetch error arriving
/// meanwhile must not become the cause.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failure_being_decided_stops_the_supply_and_keeps_its_cause() {
    let splits = Splits::new(8);
    let gate = Arc::new(ReadCloseGate::default());
    let _release = gate.release_guard();
    let busy = ScriptedSource::new([Turn::Hold(gate.clone()), Turn::Fail]);
    let quiet = ScriptedSource::new([Turn::NotReady(None)]);
    let (busy_log, quiet_log) = (busy.log(), quiet.log());
    let mut layout = Layout::new(&[(2, &[7, 8])]);
    let [installed, refused] = layout.stages[0][..] else {
        unreachable!()
    };
    layout.uncreated = Some(refused);
    let mut bench = Bench::open_layout(
        layout,
        &splits,
        vec![(0, 7, busy), (0, 8, quiet)],
        Duration::MAX,
    );
    bench.install(installed);
    bench
        .until(|bench| gate.entered() && quiet_log.counts().0 == 1 && bench.jobs.split.len() == 1)
        .await;

    bench.end_creation(refused, |_| OperationReplyResult::Local {
        result: LocalDispatchResult::TransportUnknown,
        failure: None,
        protocol_failure: None,
        detail: None,
    });
    assert!(bench.script.core.split_supply_allowed());
    bench.script.now = bench.script.core.next_deadline().unwrap();
    bench.settle();
    bench.end_creation(refused, |op| {
        OperationReplyResult::Worker(OperationResult::Verdict {
            outcome: match op {
                OperationIntent::CreationHeader { .. } => OperationOutcome::IdentityMismatch,
                _ => OperationOutcome::NodeExecutionNotEstablished,
            },
            detail: None,
            acknowledgement: Some(AckPayload::None),
        })
    });
    assert!(!bench.script.core.split_supply_allowed());

    gate.release();
    bench.until_closed().await;
    assert_eq!(busy_log.counts(), (1, 1, 1));
    assert_eq!(quiet_log.counts(), (1, 1, 1));
    assert!(bench.sent.is_empty() && bench.causes.is_empty());
    assert!(bench.failure().is_none());

    bench.replace_process(refused, installed.worker_process_id());
    assert!(matches!(
        bench.failure(),
        Some(AttemptFailure::BackendReplaced { original, .. })
            if *original == refused.worker_process_id()
    ));
    bench.shutdown().await;
}
