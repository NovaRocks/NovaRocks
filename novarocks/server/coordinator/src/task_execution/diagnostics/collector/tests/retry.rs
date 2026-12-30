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

//! A silent Worker is asked again while somebody waits and cleanup lasts.

use super::*;
use StatementDetailMissingReason as Missing;

fn starts(run: &Running, millis: &[u64]) -> Vec<Instant> {
    let offsets = millis.iter().map(|&ms| Duration::from_millis(ms));
    offsets.map(|offset| run.origin + offset).collect()
}

#[tokio::test(start_paused = true)]
async fn a_waiting_snapshot_retries_with_growing_pauses_until_complete() {
    let run = Running::new(1, 1, EXPLAIN);
    let (task, node) = (run.tasks[0], run.nodes[0]);
    let ready = run.ready(secs(60));
    run.stop(task);
    run.node(node, NodeInfo::Readable);
    turn().await;
    for pause in [100, 200, 400, 800, 1_000, 1_000] {
        run.workers.answer_task(task, unanswered());
        run.workers.answer_node(node, unanswered());
        after(millis(pause)).await;
        assert!(run.snapshot(ready).is_none());
    }
    let expected = starts(&run, &[0, 100, 300, 700, 1_500, 2_500, 3_500]);
    assert_eq!(run.workers.task_starts(task), expected);
    assert_eq!(run.workers.node_starts(node), expected);
    assert_eq!(
        run.workers.task_deadlines(task).last(),
        Some(&(run.origin + millis(8_500)))
    );
    run.workers.answer_task(task, read(task));
    run.workers.answer_node(node, node_read());
    turn().await;
    let snapshot = run.snapshot(ready).unwrap();
    assert!(snapshot.complete());
    assert_eq!(snapshot.closure, ProfileDiagnosticClosure::FrontierSettled);
    run.details().available(task);
}

#[tokio::test(start_paused = true)]
async fn retries_before_readiness_then_follow_its_cleanup_deadline() {
    let mut run = Running::new(1, 0, EXPLAIN);
    let task = run.tasks[0];
    run.stop(task);
    // Every attempt runs into its own five second limit.
    after(secs(70)).await;
    let before = run.workers.task_starts(task).len();
    assert!(before > 10, "{before}");
    let ready = run.ready(secs(90));
    after(secs(19)).await;
    assert!(run.workers.task_starts(task).len() > before);
    assert!(run.snapshot(ready).is_none());
    after(secs(1)).await;
    let snapshot = run.snapshot(ready).unwrap();
    assert_eq!(
        snapshot.closure,
        ProfileDiagnosticClosure::ObservationDeadline
    );
    assert_eq!(
        missing(&snapshot, task),
        Some(ProfileDiagnosticMissing::ReadFailed)
    );
    let frozen = run.workers.task_starts(task).len();
    run.finish().await;
    assert_eq!(run.elapsed(), secs(90));
    assert_eq!(run.workers.task_starts(task).len(), frozen);
    assert_eq!(run.details().missing(task), Missing::Lost);
}

#[tokio::test(start_paused = true)]
async fn retries_end_with_the_last_consumer_and_started_reads_finish() {
    let mut run = Running::new(3, 0, EXPLAIN);
    let [pausing, answered, silent] = run.tasks[..] else {
        unreachable!()
    };
    run.ready(secs(60));
    for &task in &run.tasks {
        run.stop(task);
    }
    turn().await;
    run.workers.answer_task(pausing, unanswered());
    turn().await;
    // The query details still want the answer that EXPLAIN gave up.
    run.observer = None;
    turn().await;
    assert_eq!(run.details().missing(pausing), Missing::Pending);
    run.released.store(true, Ordering::SeqCst);
    run.workers.answer_task(answered, read(answered));
    turn().await;
    assert_eq!(run.details().missing(pausing), Missing::Lost);
    run.workers.answer_task(silent, unanswered());
    run.finish().await;
    assert_eq!(run.elapsed(), Duration::ZERO);
    run.details().available(answered);
    assert_eq!(run.details().missing(silent), Missing::Lost);
    for &task in &run.tasks {
        assert_eq!(run.workers.task_starts(task), [run.origin]);
    }
}

#[tokio::test(start_paused = true)]
async fn a_published_snapshot_ends_a_pending_pause() {
    let mut run = Running::new(1, 0, EXPLAIN);
    let task = run.tasks[0];
    let ready = run.ready(millis(50));
    run.stop(task);
    turn().await;
    run.workers.answer_task(task, unanswered());
    after(millis(50)).await;
    assert_eq!(
        missing(&run.snapshot(ready).unwrap(), task),
        Some(ProfileDiagnosticMissing::ReadFailed)
    );
    assert_eq!(run.details().missing(task), Missing::Lost);
    run.finish().await;
    assert_eq!(run.elapsed(), millis(50));
    assert_eq!(run.workers.task_starts(task), [run.origin]);
}

#[tokio::test(start_paused = true)]
async fn a_lost_writer_without_readiness_ends_retries() {
    let mut run = Running::new(1, 0, EXPLAIN);
    let task = run.tasks[0];
    run.stop(task);
    turn().await;
    run.workers.answer_task(task, unanswered());
    turn().await;
    run.finish().await;
    assert_eq!(run.elapsed(), Duration::ZERO);
    assert_eq!(run.workers.task_starts(task), [run.origin]);
    assert_eq!(run.details().missing(task), Missing::Lost);
}

#[tokio::test(start_paused = true)]
async fn details_alone_retry_until_cleanup_ends() {
    let mut run = Running::new(2, 0, DETAILS);
    let [recovered, lost] = run.tasks[..] else {
        unreachable!()
    };
    run.stop(recovered);
    run.stop(lost);
    turn().await;
    for pause in [100, 200, 400] {
        for task in [recovered, lost] {
            run.workers.answer_task(task, unanswered());
        }
        after(millis(pause)).await;
    }
    for task in [recovered, lost] {
        assert_eq!(
            run.workers.task_starts(task),
            starts(&run, &[0, 100, 300, 700])
        );
        assert_eq!(run.details().missing(task), Missing::Pending);
    }
    run.workers.answer_task(recovered, read(recovered));
    turn().await;
    run.details().available(recovered);
    run.until(secs(20));
    // The writer may leave: the reads it handed over keep their deadline.
    run.finish().await;
    assert_eq!(run.elapsed(), secs(20));
    assert!(run.workers.task_starts(lost).len() > 5);
    assert_eq!(run.workers.task_starts(recovered).len(), 4);
    assert_eq!(run.details().missing(lost), Missing::Lost);
}

#[tokio::test(start_paused = true)]
async fn the_earliest_deadline_holds_and_nothing_is_read_after_it() {
    let mut run = Running::new(2, 1, EXPLAIN);
    let [early, late] = run.tasks[..] else {
        unreachable!()
    };
    run.until(secs(3));
    run.until(secs(30));
    run.stop(early);
    after(secs(3)).await;
    assert_eq!(run.details().missing(early), Missing::Lost);
    run.stop(late);
    run.node(run.nodes[0], NodeInfo::Readable);
    turn().await;
    assert_eq!(run.details().missing(late), Missing::Lost);
    assert!(run.workers.task_starts(late).is_empty());
    assert!(run.workers.node_starts(run.nodes[0]).is_empty());
    run.finish().await;
    assert_eq!(run.elapsed(), secs(3));
}

#[tokio::test(start_paused = true)]
async fn a_definite_answer_is_never_asked_again() {
    let mut run = Running::new(3, 2, EXPLAIN);
    let [gone, foreign, undecodable] = run.tasks[..] else {
        unreachable!()
    };
    let [node_gone, node_undecodable] = run.nodes[..] else {
        unreachable!()
    };
    let ready = run.ready(secs(60));
    for &task in &run.tasks {
        run.stop(task);
    }
    for &node in &run.nodes {
        run.node(node, NodeInfo::Readable);
    }
    turn().await;
    let outcome = OperationOutcome::Gone;
    run.workers
        .answer_task(gone, Ok(FinalTaskInfoRead::Unavailable(outcome)));
    run.workers.answer_task(foreign, read(gone));
    run.workers.answer_task(undecodable, refused());
    run.workers.answer_node(
        node_gone,
        Ok(FinalNodeExecutionInfoRead::Unavailable(outcome)),
    );
    run.workers.answer_node(node_undecodable, refused());
    turn().await;
    let snapshot = run.snapshot(ready).unwrap();
    for (task, expected) in [
        (gone, ProfileDiagnosticMissing::Unavailable(outcome)),
        (foreign, ProfileDiagnosticMissing::StopVersionMismatch),
        (undecodable, ProfileDiagnosticMissing::ReadFailed),
    ] {
        assert_eq!(missing(&snapshot, task), Some(expected));
    }
    assert!(!snapshot.runtime_filters.is_complete());
    run.finish().await;
    assert_eq!(run.elapsed(), Duration::ZERO);
    for &task in &run.tasks {
        assert_eq!(run.workers.task_starts(task).len(), 1);
    }
    for &node in &run.nodes {
        assert_eq!(run.workers.node_starts(node).len(), 1);
    }
}
