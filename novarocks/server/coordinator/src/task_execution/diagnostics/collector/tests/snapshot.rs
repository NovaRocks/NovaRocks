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

//! One immutable EXPLAIN ANALYZE snapshot, cut by the facts or the deadline.

use super::*;
use StatementDetailMissingReason as Missing;

const SPLIT_EXPLAIN: Demand = Demand {
    split: true,
    ..EXPLAIN
};

fn split_profile(files: u64) -> ProfileSplitDiagnostic {
    ProfileSplitDiagnostic::Available(SplitSourceProfile {
        files_considered: files,
        ..SplitSourceProfile::default()
    })
}

#[tokio::test(start_paused = true)]
async fn settled_facts_publish_at_once_in_graph_order() {
    let run = Running::new(4, 0, EXPLAIN);
    for index in [2, 0, 3, 1] {
        run.stop(run.tasks[index]);
        turn().await;
        run.workers
            .answer_task(run.tasks[index], read(run.tasks[index]));
    }
    turn().await;
    after(secs(2)).await;
    let ready = run.ready(secs(60));
    turn().await;
    let snapshot = run.snapshot(ready).expect("no wait for the deadline");
    assert_eq!(run.elapsed(), secs(2));
    assert!(snapshot.complete());
    assert_eq!(snapshot.ready, ready);
    assert_eq!(snapshot.closure, ProfileDiagnosticClosure::FrontierSettled);
    let graph: Vec<_> = run.tasks.iter().rev().copied().collect();
    let rows: Vec<_> = snapshot.tasks.iter().map(|(task, _)| *task).collect();
    assert_eq!(rows, graph);
    let fragments: Vec<_> = graph.iter().map(|&task| (task, 7)).collect();
    assert_eq!(snapshot.fragments.as_ref(), fragments);
    // The snapshot and the query details share one copy.
    for (task, row) in &snapshot.tasks {
        let ProfileTaskDiagnostic::Available(info) = row else {
            unreachable!()
        };
        assert!(Arc::ptr_eq(info, &run.details().available(*task)));
        assert_eq!(Arc::strong_count(info), 2);
    }
}

#[tokio::test(start_paused = true)]
async fn a_stop_long_after_readiness_is_still_included() {
    let run = Running::new(2, 0, EXPLAIN);
    let ready = run.ready(secs(60));
    run.stop(run.tasks[0]);
    turn().await;
    run.workers.answer_task(run.tasks[0], read(run.tasks[0]));
    after(secs(30)).await;
    assert!(run.snapshot(ready).is_none());
    run.stop(run.tasks[1]);
    turn().await;
    run.workers.answer_task(run.tasks[1], read(run.tasks[1]));
    turn().await;
    let snapshot = run.snapshot(ready).unwrap();
    assert!(snapshot.complete());
    assert_eq!(snapshot.closure, ProfileDiagnosticClosure::FrontierSettled);
}

#[tokio::test(start_paused = true)]
async fn the_deadline_freezes_each_reason_and_later_content_changes_only_details() {
    let run = Running::new(4, 0, EXPLAIN);
    let [read_in_time, pending, also_pending, running] = run.tasks[..] else {
        unreachable!()
    };
    let ready = run.ready(secs(60));
    run.stop(read_in_time);
    turn().await;
    run.workers.answer_task(read_in_time, read(read_in_time));
    after(secs(58)).await;
    run.stop(pending);
    run.stop(also_pending);
    after(secs(2)).await;
    let snapshot = run.snapshot(ready).unwrap();
    assert_eq!(
        snapshot.closure,
        ProfileDiagnosticClosure::ObservationDeadline
    );
    assert_eq!(
        snapshot.selected_at,
        MonotonicInstant::from_origin(secs(60))
    );
    let expected = [
        (read_in_time, None),
        (pending, Some(ProfileDiagnosticMissing::ReadPending)),
        (also_pending, Some(ProfileDiagnosticMissing::ReadPending)),
        (running, Some(ProfileDiagnosticMissing::TaskNotTerminal)),
    ];
    for (task, reason) in expected {
        assert_eq!(missing(&snapshot, task), reason);
    }
    run.workers.answer_task(pending, read(pending));
    run.workers.answer_task(also_pending, read(also_pending));
    turn().await;
    run.details().available(pending);
    run.details().available(also_pending);
    let unchanged = run.snapshot(ready).unwrap();
    assert!(Arc::ptr_eq(&snapshot, &unchanged));
    for (task, reason) in expected {
        assert_eq!(missing(&unchanged, task), reason);
    }
}

#[tokio::test(start_paused = true)]
async fn abandoned_counters_and_the_deadline_close_alike_in_either_order() {
    for facts_first in [true, false] {
        let run = Running::new(1, 1, EXPLAIN);
        let ready = run.ready(secs(60));
        turn().await;
        let abandon = || {
            run.send(CollectorInput::Counter(CounterObservation::Unavailable(
                run.tasks[0],
            )));
            run.node(run.nodes[0], NodeInfo::Unreadable);
        };
        if facts_first {
            // Both are visible when the job next runs.
            abandon();
            tokio::time::advance(secs(60)).await;
        } else {
            after(secs(60)).await;
            assert!(run.snapshot(ready).is_some());
            abandon();
        }
        turn().await;
        let snapshot = run.snapshot(ready).unwrap();
        assert_eq!(
            snapshot.closure,
            ProfileDiagnosticClosure::ObservationDeadline
        );
        assert_eq!(
            missing(&snapshot, run.tasks[0]),
            Some(ProfileDiagnosticMissing::TaskNotTerminal)
        );
        assert!(!snapshot.runtime_filters.is_complete());
    }
}

#[tokio::test(start_paused = true)]
async fn readiness_past_its_deadline_publishes_immediately() {
    let run = Running::new(1, 0, EXPLAIN);
    after(secs(3)).await;
    let ready = run.ready(secs(2));
    turn().await;
    let snapshot = run.snapshot(ready).unwrap();
    assert_eq!(run.elapsed(), secs(3));
    assert_eq!(
        snapshot.closure,
        ProfileDiagnosticClosure::ObservationDeadline
    );
}

#[tokio::test(start_paused = true)]
async fn never_taken_tasks_need_no_read() {
    let run = Running::new(3, 0, EXPLAIN);
    let [stopped, excluded, late] = run.tasks[..] else {
        unreachable!()
    };
    let ready = run.ready(secs(60));
    run.stop(stopped);
    turn().await;
    run.workers.answer_task(stopped, read(stopped));
    for fact in [
        CounterObservation::Expected([stopped, late].into()),
        CounterObservation::NotTaken(late),
    ] {
        assert!(run.snapshot(ready).is_none());
        run.send(CollectorInput::Counter(fact));
        turn().await;
    }
    let snapshot = run.snapshot(ready).unwrap();
    assert_eq!(snapshot.closure, ProfileDiagnosticClosure::FrontierSettled);
    for task in [excluded, late] {
        assert_eq!(
            missing(&snapshot, task),
            Some(ProfileDiagnosticMissing::TaskNotTerminal)
        );
        assert!(run.workers.task_starts(task).is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn the_split_profile_is_delivered_missing_or_absent() {
    use ProfileSplitDiagnosticMissing as SplitMissing;
    let failed = ProfileSplitDiagnostic::Missing(SplitMissing::Failed);
    for (split, expected) in [
        (Some(Some(split_profile(23))), split_profile(23)),
        (Some(Some(failed)), failed),
        (
            Some(None),
            ProfileSplitDiagnostic::Missing(SplitMissing::SourceGone),
        ),
        (None, split_profile(0)),
    ] {
        let mut run = Running::new(
            1,
            0,
            if split.is_some() {
                SPLIT_EXPLAIN
            } else {
                EXPLAIN
            },
        );
        let ready = run.ready(secs(60));
        run.stop(run.tasks[0]);
        turn().await;
        run.workers.answer_task(run.tasks[0], read(run.tasks[0]));
        turn().await;
        if let Some(delivery) = split {
            assert!(run.snapshot(ready).is_none(), "the split job still runs");
            let source = run.split.take().unwrap();
            if let Some(profile) = delivery {
                source.send(profile).unwrap();
            }
        }
        turn().await;
        let snapshot = run.snapshot(ready).unwrap();
        assert_eq!(snapshot.split, expected);
        assert_eq!(snapshot.closure, ProfileDiagnosticClosure::FrontierSettled);
    }
}

#[tokio::test(start_paused = true)]
async fn a_split_profile_counts_until_the_cut_and_not_after() {
    let pending = ProfileSplitDiagnostic::Missing(ProfileSplitDiagnosticMissing::Pending);
    for (in_time, expected) in [(true, split_profile(5)), (false, pending)] {
        let mut run = Running::new(1, 0, SPLIT_EXPLAIN);
        let ready = run.ready(secs(60));
        run.stop(run.tasks[0]);
        turn().await;
        run.workers.answer_task(run.tasks[0], read(run.tasks[0]));
        turn().await;
        let source = run.split.take().unwrap();
        if in_time {
            source.send(split_profile(5)).unwrap();
            tokio::time::advance(secs(60)).await;
            turn().await;
        } else {
            after(secs(60)).await;
            assert!(source.send(split_profile(5)).is_ok());
            turn().await;
        }
        assert_eq!(run.snapshot(ready).unwrap().split, expected);
    }
}

#[tokio::test(start_paused = true)]
async fn node_contributions_are_complete_only_without_a_missing_node() {
    for (last, contributions, complete) in [
        (NodeInfo::Readable, 2, true),
        (NodeInfo::NeverEstablished, 1, true),
        (NodeInfo::Unreadable, 1, false),
    ] {
        let run = Running::new(1, 2, EXPLAIN);
        let ready = run.ready(secs(60));
        run.send(CollectorInput::Counter(CounterObservation::NotTaken(
            run.tasks[0],
        )));
        run.node(run.nodes[0], NodeInfo::Readable);
        run.node(run.nodes[1], last);
        turn().await;
        run.workers.answer_node(run.nodes[0], node_read());
        if last == NodeInfo::Readable {
            run.workers.answer_node(run.nodes[1], node_read());
        }
        turn().await;
        let snapshot = run.snapshot(ready).unwrap();
        let filters = &snapshot.runtime_filters;
        assert_eq!(filters.is_complete(), complete, "{last:?}");
        let reported: Vec<_> = filters.contributions().iter().map(|(id, _)| *id).collect();
        let expected: Vec<_> = run.nodes[..contributions]
            .iter()
            .map(|node| node.worker_process_id())
            .collect();
        assert_eq!(reported, expected);
    }
}

#[tokio::test(start_paused = true)]
async fn unread_details_stay_pending_until_their_read_settles() {
    let mut run = Running::new(1, 0, EXPLAIN);
    let task = run.tasks[0];
    let ready = run.ready(secs(1));
    run.stop(task);
    after(secs(1)).await;
    assert_eq!(
        missing(&run.snapshot(ready).unwrap(), task),
        Some(ProfileDiagnosticMissing::ReadPending)
    );
    assert_eq!(run.details().missing(task), Missing::Pending);
    run.finish().await;
    assert_eq!(run.elapsed(), secs(5));
    assert_eq!(run.details().missing(task), Missing::Lost);
}
