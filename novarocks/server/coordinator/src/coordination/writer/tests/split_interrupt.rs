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

//! A cancellation or a job panic while a source is being read or closed. The
//! same moments of an open are in `attempt_initialization/tests/scope_opening.rs`,
//! and the loss of the writer is in `supervision/tests/split_takeover.rs`.

use super::split_bench::Bench;
use super::*;
use crate::{
    coordination::jobs::SplitJob,
    fixtures::{
        recipe::ReadCloseGate,
        splits::{CloseResult, ScriptedSource, Splits, Turn},
    },
};

#[derive(Clone, Copy, Debug, PartialEq)]
enum Moment {
    Fetch,
    /// The close that follows the last batch.
    LastClose,
    /// The close of a source whose scan no Task needs.
    IdleClose,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancellation_joins_the_running_call_and_hands_nothing_over() {
    for moment in [Moment::Fetch, Moment::LastClose, Moment::IdleClose] {
        let splits = Splits::new(8);
        let gate = Arc::new(ReadCloseGate::default());
        let _release = gate.release_guard();
        let split = splits.split(100, 1);
        let mut source = ScriptedSource::new(match moment {
            Moment::Fetch => vec![Turn::Hold(gate.clone()), Turn::Last(vec![split])],
            Moment::LastClose => vec![Turn::Last(vec![split])],
            Moment::IdleClose => vec![Turn::NotReady(None)],
        });
        // An error of this close must not become the query's failure.
        source.close = CloseResult::Fail;
        if moment != Moment::Fetch {
            source.close_gate = Some(gate.clone());
        }
        let log = source.log();
        let mut bench = Bench::open(&[(1, &[7])], &splits, vec![(0, 7, source)]);
        bench.install_all();
        let task = bench.stages[0][0];
        if moment == Moment::IdleClose {
            bench
                .until(|bench| log.counts().0 == 1 && bench.jobs.split.is_empty())
                .await;
            bench.report(task, |queue| queue.closed = true);
        }
        bench.until(|_| gate.entered()).await;

        bench.cancel();
        // The attempt is decided while the connector still holds the call.
        let decided = bench.failure().cloned();
        assert!(decided.is_some(), "{moment:?}");
        assert_eq!((log.counts().2, bench.jobs.split.len()), (0, 1));

        gate.release();
        bench.until_closed().await;
        assert_eq!(log.counts(), (1, 1, 1), "{moment:?}");
        assert_eq!(bench.failure().cloned(), decided);
        assert!(bench.sent.is_empty() && bench.causes.is_empty());
        bench.shutdown().await;
    }
}

/// Jobs that were queued but never ran when the statement stopped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fetch_still_queued_at_the_stop_closes_its_source_without_reading() {
    let splits = Splits::new(8);
    let source = ScriptedSource::new([Turn::Last(Vec::new())]);
    let log = source.log();
    let mut bench = Bench::open(&[(1, &[7])], &splits, vec![(0, 7, source)]);
    bench.hold_launch = true;
    bench.install_all();
    bench.until(|bench| bench.jobs.split.len() == 1).await;
    bench.hold_launch = false;
    bench.cancel();
    bench.until_closed().await;
    assert_eq!(log.counts(), (0, 1, 1));
    bench.shutdown().await;
}

/// The job itself panics, outside every connector callback.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panicking_job_takes_only_its_own_source_with_it() {
    for moment in [Moment::Fetch, Moment::IdleClose] {
        let splits = Splits::new(8);
        let victim = ScriptedSource::new([Turn::NotReady(None)]);
        let other = ScriptedSource::new([Turn::NotReady(None)]);
        let (log, other_log) = (victim.log(), other.log());
        let mut bench = Bench::open(
            &[(1, &[7]), (1, &[8])],
            &splits,
            vec![(0, 7, victim), (1, 8, other)],
        );
        let scan = bench.scan(0, 7);
        bench.panics = Some((scan, |job| matches!(job, SplitJob::Fetch)));
        if moment == Moment::IdleClose {
            bench.panics = Some((scan, |job| matches!(job, SplitJob::Close(_))));
        }
        bench.install_all();
        if moment == Moment::Fetch {
            bench.until_closed().await;
            // The panic is the one cause, and it stops the other scan too.
            assert_eq!(bench.causes.len(), 1);
            assert!(bench.failure().is_some());
            assert_eq!(log.counts(), (0, 0, 1));
            assert_eq!(other_log.counts().1, 1);
        } else {
            bench
                .until(|bench| {
                    log.counts().0 == 1 && other_log.counts().0 == 1 && bench.jobs.split.is_empty()
                })
                .await;
            let task = bench.stages[0][0];
            bench.report(task, |queue| queue.closed = true);
            bench
                .until(|bench| log.counts().2 == 1 && bench.jobs.split.is_empty())
                .await;
            // That scan was no longer needed, so the query goes on.
            assert!(bench.failure().is_none() && bench.causes.is_empty());
            assert_eq!(log.counts(), (1, 0, 1));
            assert_eq!(other_log.counts(), (1, 0, 0));
            bench.cancel();
            bench.until_closed().await;
        }
        assert_eq!((other_log.counts().1, other_log.counts().2), (1, 1));
        // The panicking job took the source's counters along.
        assert_eq!(bench.published(), Some(None));
        assert!(bench.sent.is_empty());
        bench.shutdown().await;
    }
}
