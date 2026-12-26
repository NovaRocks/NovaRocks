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

//! The job ends with its last read, whatever the writer managed to deliver.

use super::*;

#[tokio::test(start_paused = true)]
async fn a_closed_input_waits_for_started_reads() {
    let mut run = Running::new(1, 0, DETAILS);
    let task = run.tasks[0];
    run.stop(task);
    run.input = None;
    after(secs(4)).await;
    assert!(!run.job.is_finished());
    run.workers.answer_task(task, read(task));
    run.finish().await;
    assert_eq!(run.elapsed(), secs(4));
    run.details().available(task);
}

#[tokio::test(start_paused = true)]
async fn no_readiness_means_no_snapshot() {
    let mut run = Running::new(1, 0, EXPLAIN);
    let task = run.tasks[0];
    run.stop(task);
    turn().await;
    run.workers.answer_task(task, read(task));
    run.finish().await;
    let mut observer = run.observer.take().unwrap();
    assert!(observer.changed().await.is_err());
    run.details().available(task);
}

#[tokio::test(start_paused = true)]
async fn a_lost_writer_publishes_after_the_reads_it_handed_over() {
    let mut run = Running::new(
        3,
        1,
        Demand {
            split: true,
            ..EXPLAIN
        },
    );
    let [answered, silent, running] = run.tasks[..] else {
        unreachable!()
    };
    let ready = run.ready(secs(60));
    run.stop(answered);
    run.stop(silent);
    turn().await;
    run.workers.answer_task(answered, read(answered));
    run.input = None;
    after(millis(4_999)).await;
    assert!(run.snapshot(ready).is_none());
    // A silent read is retried while the snapshot is still awaited.
    after(millis(101)).await;
    assert_eq!(run.workers.task_starts(silent).len(), 2);
    run.workers.answer_task(silent, read(silent));
    run.finish().await;
    assert_eq!(run.elapsed(), millis(5_100));
    let snapshot = run.snapshot(ready).unwrap();
    assert_eq!(snapshot.closure, ProfileDiagnosticClosure::FrontierSettled);
    for (task, expected) in [
        (answered, None),
        (silent, None),
        (running, Some(ProfileDiagnosticMissing::TaskNotTerminal)),
    ] {
        assert_eq!(missing(&snapshot, task), expected);
    }
    assert!(!snapshot.runtime_filters.is_complete());
    assert_eq!(
        snapshot.split,
        ProfileSplitDiagnostic::Missing(ProfileSplitDiagnosticMissing::Pending)
    );
}

#[tokio::test(start_paused = true)]
async fn a_split_profile_delivered_with_the_last_fact_is_not_lost() {
    let mut run = Running::new(
        1,
        0,
        Demand {
            split: true,
            ..EXPLAIN
        },
    );
    let profile = ProfileSplitDiagnostic::Available(SplitSourceProfile::default());
    let ready = run.ready(secs(60));
    run.send(CollectorInput::Counter(CounterObservation::NotTaken(
        run.tasks[0],
    )));
    run.split.take().unwrap().send(profile).unwrap();
    run.finish().await;
    assert_eq!(run.snapshot(ready).unwrap().split, profile);
}

#[tokio::test(start_paused = true)]
async fn the_rollup_is_delivered_once_and_only_from_every_node() {
    const ROLLUP: Demand = Demand {
        details: false,
        rollup: true,
        ..DETAILS
    };
    let mut run = Running::new(1, 2, ROLLUP);
    run.node(run.nodes[0], NodeInfo::NeverEstablished);
    run.node(run.nodes[1], NodeInfo::Readable);
    turn().await;
    run.workers.answer_node(run.nodes[1], node_read());
    turn().await;
    let rollup = run.rollup.take().unwrap().now_or_never();
    let Some(Ok(RuntimeFilterTerminalRollupSnapshot::Available(rollup))) = rollup else {
        panic!("every node has settled: {rollup:?}")
    };
    let participants: Vec<_> = rollup
        .participants
        .iter()
        .map(|row| row.participant.process_id)
        .collect();
    assert_eq!(participants, [run.nodes[1].worker_process_id()]);
    run.finish().await;

    for unreadable in [true, false] {
        let mut run = Running::new(1, 2, ROLLUP);
        run.node(run.nodes[0], NodeInfo::Readable);
        if unreadable {
            run.node(run.nodes[1], NodeInfo::Unreadable);
        }
        turn().await;
        run.workers.answer_node(run.nodes[0], node_read());
        run.finish().await;
        assert_eq!(
            run.rollup.take().unwrap().await.unwrap(),
            RuntimeFilterTerminalRollupSnapshot::Unavailable(
                RuntimeFilterTerminalRollupUnavailable::TerminalOutcomesIncomplete
            )
        );
    }
}

#[tokio::test(start_paused = true)]
async fn an_unregistered_attempt_still_gets_its_snapshot() {
    let mut run = Running::new(
        1,
        0,
        Demand {
            details: false,
            ..EXPLAIN
        },
    );
    let task = run.tasks[0];
    let ready = run.ready(secs(60));
    run.stop(task);
    turn().await;
    run.workers.answer_task(task, read(task));
    run.finish().await;
    assert!(run.snapshot(ready).unwrap().complete());
}
