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

//! What is read, how long each read may take and where its content goes.

use super::*;
use StatementDetailMissingReason as Missing;

#[tokio::test(start_paused = true)]
async fn a_silent_worker_delays_neither_its_peers_nor_the_exit_per_task() {
    let mut run = Running::new(8, 0, DETAILS);
    for &task in &run.tasks {
        run.stop(task);
    }
    turn().await;
    for &task in &run.tasks {
        assert_eq!(run.workers.task_starts(task), [run.origin]);
    }
    let silent = run.tasks[0].worker_process_id();
    let (held, answered): (Vec<_>, Vec<_>) = run
        .tasks
        .iter()
        .partition(|task| task.worker_process_id() == silent);
    assert_eq!((held.len(), answered.len()), (4, 4));
    for &task in &answered {
        run.workers.answer_task(task, read(task));
    }
    turn().await;
    assert_eq!(run.elapsed(), Duration::ZERO);
    for &task in &answered {
        run.details().available(task);
    }
    for &task in &held {
        assert_eq!(run.details().missing(task), Missing::Pending);
    }
    run.finish().await;
    assert_eq!(run.elapsed(), secs(5));
    for &task in &held {
        assert_eq!(run.details().missing(task), Missing::Lost);
    }
}

#[tokio::test(start_paused = true)]
async fn each_read_is_limited_from_its_own_start() {
    let run = Running::new(2, 0, DETAILS);
    let [early, late] = run.tasks[..] else {
        unreachable!()
    };
    run.stop(early);
    after(secs(3)).await;
    run.stop(late);
    turn().await;
    assert_eq!(run.workers.task_deadlines(early), [run.origin + secs(5)]);
    assert_eq!(run.workers.task_deadlines(late), [run.origin + secs(8)]);
    after(millis(4_900)).await;
    // The first one ran out of time and was asked again after a pause.
    assert_eq!(
        run.workers.task_starts(early),
        [run.origin, run.origin + millis(5_100)]
    );
    assert_eq!(run.workers.task_starts(late), [run.origin + secs(3)]);
    run.workers.answer_task(late, read(late));
    turn().await;
    run.details().available(late);
}

#[tokio::test(start_paused = true)]
async fn repeated_facts_start_no_second_read() {
    let run = Running::new(3, 1, EXPLAIN);
    let node = run.nodes[0];
    for &task in &run.tasks {
        run.stop(task);
        run.stop(task);
    }
    run.node(node, NodeInfo::Readable);
    run.node(node, NodeInfo::Readable);
    turn().await;
    for &task in &run.tasks {
        run.workers.answer_task(task, read(task));
    }
    run.workers.answer_node(node, node_read());
    turn().await;
    for &task in &run.tasks {
        run.stop(task);
    }
    run.node(node, NodeInfo::Readable);
    turn().await;
    for &task in &run.tasks {
        assert_eq!(run.workers.task_starts(task).len(), 1);
    }
    assert_eq!(run.workers.node_starts(node).len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_rollup_alone_reads_nodes_but_no_task() {
    let mut run = Running::new(
        2,
        1,
        Demand {
            details: false,
            rollup: true,
            ..DETAILS
        },
    );
    for &task in &run.tasks {
        run.stop(task);
    }
    run.node(run.nodes[0], NodeInfo::Readable);
    turn().await;
    run.workers.answer_node(run.nodes[0], node_read());
    run.finish().await;
    for &task in &run.tasks {
        assert!(run.workers.task_starts(task).is_empty());
    }
    assert!(matches!(
        run.rollup.take().unwrap().await.unwrap(),
        RuntimeFilterTerminalRollupSnapshot::Available(_)
    ));
}

#[tokio::test(start_paused = true)]
async fn content_of_another_task_or_stop_is_discarded() {
    let run = Running::new(2, 0, EXPLAIN);
    let [foreign, restopped] = run.tasks[..] else {
        unreachable!()
    };
    run.stop(foreign);
    run.stop(restopped);
    turn().await;
    let other_task = info(restopped);
    let key = FinalTaskInfoKey::new(restopped, TaskStopVersion::new(2).unwrap());
    let other_stop = Arc::new(FinalTaskInfo::new(key, Vec::new(), false));
    let dropped = [Arc::downgrade(&other_task), Arc::downgrade(&other_stop)];
    for (task, content) in [(foreign, other_task), (restopped, other_stop)] {
        run.workers
            .answer_task(task, Ok(FinalTaskInfoRead::Available(content)));
    }
    let ready = run.ready(secs(60));
    turn().await;
    let snapshot = run.snapshot(ready).unwrap();
    for task in [foreign, restopped] {
        assert_eq!(
            missing(&snapshot, task),
            Some(ProfileDiagnosticMissing::StopVersionMismatch)
        );
        assert_eq!(run.details().missing(task), Missing::Unavailable);
        assert_eq!(run.workers.task_starts(task).len(), 1);
    }
    assert!(dropped.iter().all(|content| content.upgrade().is_none()));
}

#[tokio::test(start_paused = true)]
async fn each_answer_reaches_query_details_as_it_arrives() {
    let run = Running::new(5, 0, DETAILS);
    let [available, gone, exhausted, not_ready, undecodable] = run.tasks[..] else {
        unreachable!()
    };
    for &task in &run.tasks {
        run.stop(task);
    }
    turn().await;
    let outcome = |outcome| Ok(FinalTaskInfoRead::Unavailable(outcome));
    for (task, reply, expected) in [
        (gone, outcome(OperationOutcome::Gone), Missing::Lost),
        (
            exhausted,
            outcome(OperationOutcome::ResourceExhausted),
            Missing::StorageUnavailable,
        ),
        (
            not_ready,
            outcome(OperationOutcome::NotReady),
            Missing::Unavailable,
        ),
        (undecodable, refused(), Missing::Lost),
    ] {
        assert_eq!(run.details().missing(task), Missing::Pending);
        run.workers.answer_task(task, reply);
        turn().await;
        assert_eq!(run.details().missing(task), expected);
        assert_eq!(run.details().missing(available), Missing::Pending);
    }
    let original = info(available);
    run.workers.answer_task(
        available,
        Ok(FinalTaskInfoRead::Available(original.clone())),
    );
    turn().await;
    assert!(Arc::ptr_eq(&run.details().available(available), &original));
    // Nobody asked for a snapshot, so only the test and the details hold it.
    assert_eq!(Arc::strong_count(&original), 2);
}

#[tokio::test(start_paused = true)]
async fn a_refused_detail_write_affects_neither_its_peers_nor_the_snapshot() {
    let run = Running::new(2, 0, EXPLAIN);
    let [refused, accepted] = run.tasks[..] else {
        unreachable!()
    };
    // Query details never saw this stop and therefore refuse its content.
    run.send(CollectorInput::Counter(CounterObservation::Stopped(
        stopped(refused),
    )));
    run.stop(accepted);
    turn().await;
    for task in [refused, accepted] {
        run.workers.answer_task(task, read(task));
    }
    let ready = run.ready(secs(60));
    turn().await;
    let snapshot = run.snapshot(ready).unwrap();
    assert!(snapshot.complete());
    assert_eq!(run.details().missing(refused), Missing::Pending);
    run.details().available(accepted);
    let writer = run.details().writer();
    writer.close_operator_details(refused.query_execution_id());
    assert_eq!(run.details().missing(refused), Missing::Lost);
}
