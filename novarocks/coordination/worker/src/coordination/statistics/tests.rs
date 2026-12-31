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

use super::*;
use crate::coordination::message::Inbox;
use novarocks_execution_types::{
    AttemptId, OperatorStats, PlanNodeId, QueryExecutionId, QueryId, SafeDetail, SplitProgress,
    StageId, TaskId,
};

fn fixture() -> (Inbox, TaskStatisticsProducer, TaskStatisticsFinalizer) {
    measured(Arc::new(IdleMeasurements))
}
fn measured(
    m: Arc<dyn TaskMeasurements>,
) -> (Inbox, TaskStatisticsProducer, TaskStatisticsFinalizer) {
    let inbox = Inbox::default();
    let task = TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(8, 37), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let (producer, finalizer) = TaskStatisticsProducer::new(task, inbox.sender.clone(), m);
    (inbox, producer, finalizer)
}

fn sample(rows: u64, truncated: bool) -> TerminalStatistics {
    TerminalStatistics {
        statistics: vec![
            OperatorStats::new(1, SafeDetail::truncating("scan")).with_output_rows(rows),
        ],
        truncated,
    }
}

fn take(inbox: &mut Inbox, producer: &TaskStatisticsProducer) -> Statistics {
    inbox.mark_batch();
    assert!(matches!(inbox.next_in_batch(),
        Some(NodeMessage::SnapshotReady { task }) if task == producer.identity()
    ));
    assert!(inbox.next_in_batch().is_none());
    producer.take().unwrap()
}

#[test]
fn one_notification_per_fill_and_last_sample_survives_a_returning_producer() {
    let (mut inbox, producer, finalizer) = fixture();
    assert_eq!(producer.identity(), finalizer.identity());
    assert!(producer.take().is_none());
    for rows in 1..=12 {
        assert_eq!(
            producer.submit(sample(rows, rows == 4)),
            StatisticsSubmission::Pending
        );
    }
    assert_eq!(inbox.sender.snapshot().messages, 1);
    assert_eq!(
        take(&mut inbox, &producer).operators,
        Some(sample(12, true))
    );
    assert!(producer.take().is_none());

    let other = producer.clone();
    std::thread::spawn(move || other.submit(sample(13, false)))
        .join()
        .unwrap();
    assert_eq!(
        take(&mut inbox, &producer).operators,
        Some(sample(13, true))
    );
    assert_eq!(finalizer.seal_for_terminal(None), Some(sample(13, true)));
    assert_eq!(
        producer.submit(sample(14, false)),
        StatisticsSubmission::Sealed
    );
    assert_eq!(inbox.sender.snapshot().messages, 0);
}

#[test]
fn terminal_seal_takes_the_latest_undispatched_or_explicit_final_sample() {
    for explicit in [false, true] {
        let (mut inbox, producer, finalizer) = fixture();
        producer.submit(sample(1, true));
        producer.submit(sample(2, false));
        let final_sample = finalizer.seal_for_terminal(explicit.then(|| sample(3, false)));
        assert_eq!(
            final_sample,
            Some(sample(if explicit { 3 } else { 2 }, true))
        );
        inbox.mark_batch();
        assert!(matches!(
            inbox.next_in_batch(),
            Some(NodeMessage::SnapshotReady { .. })
        ));
        assert!(producer.take().is_none());
        assert_eq!(
            producer.sample_execution(None),
            StatisticsSubmission::Sealed
        );
    }
}

#[test]
fn actual_stop_keeps_lane_inputs_independent_of_the_last_periodic_report() {
    use novarocks_execution_types::LaneInputStats;
    let (_inbox, producer, finalizer) = fixture();
    producer.submit(sample(5, false));
    let inputs = LaneInputStats::single(6).merge(LaneInputStats::single(0));
    let row = OperatorStats::new(7, SafeDetail::truncating("sort"))
        .with_rows(6, 2)
        .with_lane_inputs(inputs)
        .with_counters_truncated();
    let (final_snapshot, _, _, _) = finalizer.seal_execution(TerminalStatistics {
        statistics: vec![row.clone()],
        truncated: false,
    });
    let final_snapshot = final_snapshot.unwrap();
    assert_eq!(final_snapshot.statistics, [row]);
    assert!(!final_snapshot.truncated);
}

#[test]
fn every_operator_of_a_wide_task_reaches_the_reader() {
    let (_inbox, producer, finalizer) = fixture();
    let input = TerminalStatistics {
        statistics: vec![OperatorStats::new(1, SafeDetail::truncating("scan")); 5_000],
        truncated: false,
    };
    producer.submit(input.clone());
    let periodic = producer.take().unwrap().operators.unwrap();
    let terminal = finalizer.seal_for_terminal(Some(input)).unwrap();
    for snapshot in [periodic, terminal] {
        assert_eq!(snapshot.statistics.len(), 5_000);
        assert!(!snapshot.truncated);
    }
}

#[cfg(novarocks_dev_controls)]
#[test]
fn overlapping_samples_read_counters_in_acceptance_order() {
    let measurements = Arc::new(TestMeasurements::default());
    let (mut inbox, producer, _finalizer) = measured(measurements.clone());
    let advance = |amount| measurements.advance(amount);
    let expected = |value| TaskExecutionCounters {
        cpu_time_nanos: Some(value),
        physical_input_bytes: Some(value),
        ..TaskExecutionCounters::no_work()
    };

    // Both samplers have collected their inputs while the counters read 2.
    // The writer consumes A before B returns, so coalescing cannot mask a stale read.
    advance(2);
    let a = producer.collect_execution().unwrap();
    let b = producer.collect_execution().unwrap();
    advance(5);
    producer.record(None, Some(a));
    assert_eq!(take(&mut inbox, &producer).counters, Some(expected(7)));
    advance(2);
    producer.record(None, Some(b));
    assert_eq!(take(&mut inbox, &producer).counters, Some(expected(9)));

    // The later ordinal wins even if it changes no value and sends no wake.
    // The displaced sampler may still supply an independent operator update.
    let a = producer.collect_execution().unwrap();
    let b = producer.collect_execution().unwrap();
    producer.record(None, Some(b));
    assert_eq!(inbox.sender.snapshot().messages, 0);
    advance(3);
    producer.record(Some(sample(3, false)), Some(a));
    let independent = take(&mut inbox, &producer);
    assert_eq!(independent.operators, Some(sample(3, false)));
    assert_eq!(independent.counters, None);
    producer.sample_execution(None);
    producer.submit(sample(4, false));
    let next = take(&mut inbox, &producer);
    assert_eq!(next.operators, Some(sample(4, false)));
    assert_eq!(next.counters, Some(expected(12)));
}

#[test]
fn seal_supersedes_pending_and_in_flight_samples_with_fresh_counters() {
    let bytes = Arc::new(TestMeasurements::default());
    let (mut inbox, producer, finalizer) = measured(bytes.clone());
    let weak = Arc::downgrade(&producer.0);
    producer.bind_split_sampler(move || {
        // This includes the final callback made after sealing.
        assert!(weak.upgrade().unwrap().state.try_lock().is_ok());
        SplitProgressSnapshot::default()
    });
    producer.initial_split_progress();
    bytes.advance(2);
    producer.sample_execution(None);
    let in_flight = producer.collect_execution().unwrap();
    bytes.advance(7);
    let (_, _, _, latest) = finalizer.seal_execution(sample(0, false));
    assert_eq!(latest.physical_input_bytes, Some(9));
    bytes.advance(3);
    assert_eq!(
        producer.record(Some(sample(1, false)), Some(in_flight)),
        StatisticsSubmission::Sealed
    );
    inbox.mark_batch();
    assert!(matches!(
        inbox.next_in_batch(),
        Some(NodeMessage::SnapshotReady { .. })
    ));
    assert!(inbox.next_in_batch().is_none());
    assert!(producer.take().is_none());
    assert_eq!(
        producer.0.measurements.snapshot().physical_input_bytes,
        Some(12)
    );
}

#[test]
fn split_dequeue_without_rows_wakes_the_writer_and_seal_reads_the_final_queue() {
    let (mut inbox, producer, finalizer) = fixture();
    let progress = Arc::new(Mutex::new(SplitProgress {
        plan_node_id: PlanNodeId::new(7).unwrap(),
        received_through: Some(0),
        dequeued_through: None,
        queued_items: 1,
        queued_bytes: 12,
        window_bytes: 64,
        closed: false,
    }));
    let source = progress.clone();
    producer.bind_split_sampler(move || Arc::from([*source.lock().unwrap()]));
    assert_eq!(
        producer.initial_split_progress()[0],
        *progress.lock().unwrap()
    );
    let sampler = producer.memory_sampler().unwrap();
    sampler.sample();
    let first = take(&mut inbox, &producer);
    sampler.sample();
    assert_eq!(inbox.sender.snapshot().messages, 0);
    {
        let mut current = progress.lock().unwrap();
        current.dequeued_through = Some(0);
        current.queued_items = 0;
        current.queued_bytes = 0;
    }
    sampler.sample();
    producer.submit(sample(0, false));
    let second = take(&mut inbox, &producer);
    assert_eq!(first.counters, second.counters);
    assert_eq!(second.operators, Some(sample(0, false)));
    assert_eq!(second.split_progress[0], *progress.lock().unwrap());
    progress.lock().unwrap().closed = true;
    let (_, _, final_progress, _) = finalizer.seal_execution(sample(0, false));
    assert_eq!(final_progress[0], *progress.lock().unwrap());
    drop(producer);
    sampler.sample();
    assert_eq!(inbox.sender.snapshot().messages, 0);
}

#[test]
fn blocked_drivers_are_reported_on_schedule_while_no_other_measurement_moves() {
    struct Parked(Mutex<TaskExecutionCounters>);
    impl TaskMeasurements for Parked {
        fn observes_memory(&self) -> bool {
            true
        }
        fn sample_memory(&self) -> Option<TaskResourceFacts> {
            Some(TaskResourceFacts::empty().with_memory_reservation_bytes(64))
        }
        fn snapshot(&self) -> TaskExecutionCounters {
            *self.0.lock().unwrap()
        }
    }
    let running = TaskExecutionCounters {
        total_drivers: Some(2),
        running_drivers: Some(2),
        ..TaskExecutionCounters::no_work()
    };
    let parked = |blocked, memory| TaskExecutionCounters {
        blocked_drivers: Some(blocked),
        waiting_for_memory: Some(memory),
        ..running
    };
    let measurements = Arc::new(Parked(Mutex::new(running)));
    let (mut inbox, producer, finalizer) = measured(measurements.clone());
    let sampler = producer
        .memory_sampler()
        .expect("every Task observes memory");
    sampler.sample();
    assert_eq!(take(&mut inbox, &producer).counters, Some(running));
    for counters in [parked(1, false), parked(2, false), parked(2, true), running] {
        *measurements.0.lock().unwrap() = counters;
        sampler.sample();
        assert_eq!(take(&mut inbox, &producer).counters, Some(counters));
        sampler.sample();
        assert_eq!(inbox.sender.snapshot().messages, 0, "nothing changed");
    }
    let (_, _, _, sealed) = finalizer.seal_execution(sample(0, false));
    assert_eq!(sealed, running);
    *measurements.0.lock().unwrap() = parked(2, true);
    sampler.sample();
    assert_eq!(inbox.sender.snapshot().messages, 0, "sealed");
}

#[test]
fn diagnostics_coalesce_with_other_samples_and_the_last_one_outlives_the_seal() {
    let buffered = |bytes| TaskDiagnostics {
        buffered_bytes: Some(bytes),
        ..Default::default()
    };
    let (mut inbox, producer, finalizer) = fixture();
    assert_eq!(producer.latest_diagnostics(), None);
    producer.submit_diagnostics(buffered(1));
    producer.submit(sample(1, false));
    producer.submit_diagnostics(buffered(2));
    assert_eq!(inbox.sender.snapshot().messages, 1);
    let first = take(&mut inbox, &producer);
    assert_eq!(first.diagnostics, Some(buffered(2)));
    assert_eq!(first.operators, Some(sample(1, false)));

    producer.submit_diagnostics(buffered(2));
    assert_eq!(inbox.sender.snapshot().messages, 0, "nothing changed");
    producer.submit(sample(2, false));
    assert_eq!(take(&mut inbox, &producer).diagnostics, None);

    producer.submit_diagnostics(buffered(3));
    finalizer.seal_for_terminal(None);
    assert!(producer.take().is_none());
    assert_eq!(
        producer.submit_diagnostics(buffered(4)),
        StatisticsSubmission::Sealed
    );
    assert_eq!(producer.latest_diagnostics(), Some(buffered(3)));
}
