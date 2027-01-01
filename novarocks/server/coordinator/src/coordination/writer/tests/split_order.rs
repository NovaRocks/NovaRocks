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
//! A probe scan takes no batch before every split of its build was placed.

use super::split_bench::{Bench, Layout};
use super::*;
use crate::{
    fixtures::{
        recipe::HoldGate,
        splits::{
            STANDARD, ScriptedSource, Splits, Turn, awaited_feedback, filter_targets,
            filtered_source, owned_source,
        },
    },
    rpc::data_runtime::CoordinatorDataRuntime,
};
use novarocks_coordination::split::{
    ScanNodeKey,
    observation::{FilterUse, ScanWait, SourceProgress, SupplyProgress, WaitState},
};
use novarocks_query::preparation::scan_source::OwnedSource;
use std::time::Duration;

/// The probe comes first in scan order, so it is visited before its build.
const PROBE: (usize, i32) = (0, 7);
const BUILD: (usize, i32) = (1, 8);
/// One split of this weight fills a window on its own.
const FULL: u64 = 256 * STANDARD;

/// One Task per stage, and the probe of the first waits for the second.
fn ordered(splits: &Splits, probe: ScriptedSource, build: ScriptedSource) -> Bench {
    let layout = Layout::new(&[(1, &[PROBE.1]), (1, &[BUILD.1])]);
    let probe = owned_source(
        layout.execution(),
        layout.scan(PROBE.0, PROBE.1),
        Box::new(probe),
        splits.encoder(),
    );
    ordered_with(layout, splits, probe, build)
}

fn ordered_with(
    layout: Layout,
    splits: &Splits,
    probe: OwnedSource,
    build: ScriptedSource,
) -> Bench {
    let data = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let (probe_scan, build_scan) = (layout.scan(PROBE.0, PROBE.1), layout.scan(BUILD.0, BUILD.1));
    let build = owned_source(
        layout.execution(),
        build_scan,
        Box::new(build),
        splits.encoder(),
    );
    let plan = layout
        .plan(vec![probe, build], &data)
        .with_predecessors([(probe_scan, [build_scan].into())].into());
    Bench::new(layout, data, plan)
}

fn scans(bench: &Bench) -> (ScanNodeKey, ScanNodeKey) {
    let observed = bench.observation.snapshot();
    let [probe, build] = &observed[..] else {
        panic!("two scans");
    };
    (probe.scan, build.scan)
}

fn one_batch(splits: &Splits) -> ScriptedSource {
    ScriptedSource::new([Turn::Last(vec![splits.split(STANDARD, 1)])])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_probe_waits_for_the_last_placement_and_not_for_its_receipt() {
    let splits = Splits::new(8);
    let probe = one_batch(&splits);
    let build = ScriptedSource::new([Turn::Last(vec![
        splits.split(FULL, 1),
        splits.split(FULL, 2),
    ])]);
    let (probe_log, build_log) = (probe.log(), build.log());
    let mut bench = ordered(&splits, probe, build);
    let (probe_scan, build_scan) = scans(&bench);
    bench.install_all();
    let build_task = bench.stages[BUILD.0][0];
    // The source ended, but its second split found no room.
    bench
        .until(|bench| {
            build_log.counts() == (1, 1, 1)
                && bench.sent_to(build_task).len() == 1
                && bench.jobs.split.is_empty()
        })
        .await;
    for _ in 0..3 {
        bench.step();
    }
    assert_eq!(probe_log.counts(), (0, 0, 0));
    let held = bench.observed(probe_scan);
    assert_eq!(*held.builds, [build_scan]);
    assert_eq!(held.build_wait.state, WaitState::Waiting);
    assert_eq!(held.supply.source, SourceProgress::Idle);
    let mut ending = SupplyProgress {
        source: SourceProgress::Closed,
        unplaced: true,
        enumerated: true,
        unsealed_tasks: 1,
    };
    assert_eq!(bench.observed(build_scan).supply, ending);

    // The second split is placed and sent, and nobody confirms it.
    bench.silent.insert(build_task);
    bench.report(build_task, |queue| {
        queue.received_through = Some(1);
        queue.dequeued_through = Some(1);
    });
    bench.until(|_| probe_log.counts() == (1, 1, 1)).await;
    assert!(bench.outstanding.iter().any(|sent| sent.task == build_task));
    let released = bench.observed(probe_scan);
    assert!(released.builds.is_empty());
    assert_eq!(released.build_wait.state, WaitState::Finished);
    // Placed, but its end is not confirmed.
    ending.unplaced = false;
    assert_eq!(bench.observed(build_scan).supply, ending);

    bench.silent.clear();
    bench.until_closed().await;
    assert!(bench.failure().is_none());
    bench.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_build_without_splits_or_without_readers_holds_nothing_back() {
    for closed in [false, true] {
        let splits = Splits::new(8);
        let gate = Arc::new(HoldGate::default());
        let _release = gate.release_guard();
        let probe = one_batch(&splits);
        let build = ScriptedSource::new([Turn::Hold(gate.clone()), Turn::Last(Vec::new())]);
        let probe_log = probe.log();
        let mut bench = ordered(&splits, probe, build);
        bench.install_all();
        bench.until(|_| gate.entered()).await;
        for _ in 0..3 {
            bench.step();
        }
        assert_eq!(probe_log.counts(), (0, 0, 0));
        if closed {
            // The connector call is still running when its reader leaves.
            bench.report(bench.stages[BUILD.0][0], |queue| queue.closed = true);
        } else {
            gate.release();
        }
        bench.until(|_| probe_log.counts() == (1, 1, 1)).await;
        gate.release();
        bench.until_closed().await;
        assert!(bench.failure().is_none());
        bench.shutdown().await;
    }
}

/// Both waits run from the same start, so the longer one decides.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_filter_deadline_that_passes_meanwhile_wakes_nobody_and_adds_no_wait() {
    let wait = Duration::from_secs(60);
    let splits = Splits::new(8);
    let gate = Arc::new(HoldGate::default());
    let _release = gate.release_guard();
    let layout = Layout::new(&[(1, &[PROBE.1]), (1, &[BUILD.1])]);
    let scan = layout.scan(PROBE.0, PROBE.1);
    let publisher = layout.stages[PROBE.0][0].worker_process_id();
    let mut probe = one_batch(&splits);
    probe.targets = filter_targets(wait);
    let probe_log = probe.log();
    let feedback = awaited_feedback(layout.execution(), scan, publisher);
    let probe = filtered_source(scan, Box::new(probe), splits.encoder(), feedback.clone());
    let build = ScriptedSource::new([Turn::Hold(gate.clone()), Turn::Last(Vec::new())]);
    let mut bench = ordered_with(layout, &splits, probe, build);
    feedback.observe(&bench.observation);
    bench.install_all();
    bench.until(|_| gate.entered()).await;
    assert_eq!(bench.splits.next_deadline(), None);
    assert_eq!(bench.observed(scan).filters[0].usage, FilterUse::Awaited);
    bench.script.now = bench.script.now.saturating_add(wait);
    for _ in 0..3 {
        bench.step();
    }
    assert_eq!(bench.splits.next_deadline(), None);
    assert_eq!(probe_log.counts(), (0, 0, 0));
    let expired = ScanWait {
        state: WaitState::TimedOut,
        duration: Some(wait),
    };
    assert_eq!(bench.observed(scan).filter_wait, expired);
    assert_eq!(bench.observed(scan).build_wait.state, WaitState::Waiting);

    gate.release();
    bench.until_closed().await;
    assert_eq!(probe_log.counts(), (1, 1, 1));
    assert!(bench.failure().is_none());
    bench.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_probe_is_closed_without_a_fetch_when_the_attempt_ends() {
    for cancelled in [true, false] {
        let splits = Splits::new(8);
        let gate = Arc::new(HoldGate::default());
        let _release = gate.release_guard();
        let probe = one_batch(&splits);
        let build = ScriptedSource::new([Turn::Hold(gate.clone()), Turn::Fail]);
        let probe_log = probe.log();
        let mut bench = ordered(&splits, probe, build);
        bench.install_all();
        bench.until(|_| gate.entered()).await;
        if cancelled {
            bench.cancel();
        }
        gate.release();
        bench.until_closed().await;
        assert_eq!(probe_log.counts(), (0, 1, 1));
        assert!(bench.failure().is_some());
        bench.shutdown().await;
    }
}
