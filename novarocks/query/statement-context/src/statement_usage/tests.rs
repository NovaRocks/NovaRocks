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

//! Resource groups read rounded CPU time. These tests also check the exact
//! nanoseconds of a sample and the allocation shared by readers and writers.

use super::{StatementSample, StatementUsageWriter, UsageSums};
use novarocks_query_admission::{Usage, UsageSource};
use std::sync::{Arc, Barrier};

#[test]
fn reads_round_the_total_without_changing_the_nanoseconds() {
    let writer = StatementUsageWriter::new();
    let reader = writer.reader();
    for (delta, total, millis) in [
        (499_999, 499_999, 0),
        (1, 500_000, 1),
        (999_999, 1_499_999, 1),
        (1, 1_500_000, 2),
    ] {
        writer.add(delta, 0);
        let reading = reader.read();
        assert_eq!(reading.cpu_time_millis, millis);
        assert_eq!(reader.read(), reading);
        assert_eq!(reader.sample().work.cpu_time_nanos, total);
    }
}

#[test]
fn concurrent_deltas_saturate_only_the_overflowing_counter() {
    for cpu_first in [true, false] {
        let writer = StatementUsageWriter::new();
        let reader = writer.reader();
        let add = |large, small| {
            if cpu_first {
                writer.add(large, small);
            } else {
                writer.add(small, large);
            }
        };
        add(u64::MAX - 2, 10);
        let start = Barrier::new(2);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                start.wait();
                add(2, 3);
            });
            start.wait();
            add(1, 4);
        });
        let readings = || {
            let work = reader.sample().work;
            if cpu_first {
                (work.cpu_time_nanos, work.physical_input_bytes)
            } else {
                (work.physical_input_bytes, work.cpu_time_nanos)
            }
        };
        assert_eq!(readings(), (u64::MAX, 17));
        if cpu_first {
            assert_eq!(reader.read().cpu_time_millis, 18_446_744_073_710);
        } else {
            assert_eq!(reader.read().physical_input_bytes, u64::MAX);
        }
        add(1, u64::MAX - 17);
        assert_eq!(readings(), (u64::MAX, u64::MAX));
        add(0, 1);
        assert_eq!(readings(), (u64::MAX, u64::MAX));
    }
}

#[test]
fn planning_cpu_stays_out_of_what_quotas_and_the_home_page_read() {
    let writer = StatementUsageWriter::new();
    let reader = writer.reader();
    writer.add(3_000_000, 5);
    let (before, usage) = (reader.sample(), reader.read_usage());
    writer.add_planning_cpu(1_500_000);
    writer.add_planning_cpu(700_000);
    let after = reader.sample();
    assert_eq!(after.query.planning_cpu_nanos, 2_200_000);
    assert_eq!((after.work, reader.read_usage()), (before.work, usage));
}

#[test]
fn last_reader_releases_the_shared_totals() {
    let writer = StatementUsageWriter::new();
    let allocation = Arc::downgrade(&writer.0);
    let reader = writer.reader();
    let auxiliary = writer.clone();
    writer.add(600_000, 8);
    assert_eq!(
        reader.read_usage(),
        Usage {
            cpu_ms: 1,
            physical_bytes: 8
        }
    );
    drop(writer);
    auxiliary.add(600_000, i64::MAX as u64 + 1);
    drop(auxiliary);
    assert_eq!(reader.sample().work.cpu_time_nanos, 1_200_000);
    assert_eq!(reader.read().cpu_time_millis, 1);
    let bytes = i64::MAX as u64 + 9;
    assert_eq!(reader.read().physical_input_bytes, bytes);
    assert_eq!(
        reader.read_usage(),
        Usage {
            cpu_ms: 1,
            physical_bytes: bytes
        }
    );
    drop(reader);
    assert!(allocation.upgrade().is_none());
}

#[test]
fn shares_replace_what_is_held_and_keep_what_was_done() {
    const MIB: i128 = 1 << 20;
    let writer = StatementUsageWriter::new();
    let reader = writer.reader();
    assert_eq!(
        reader.sample(),
        StatementSample {
            cumulative_user_memory_byte_millis: Some(0.0),
            ..Default::default()
        }
    );
    let share = |memory, runnable, blocked, rows| UsageSums {
        user_memory_bytes: memory * MIB,
        runnable_drivers: runnable,
        blocked_drivers: blocked,
        total_drivers: 4,
        completed_drivers: 2,
        processed_rows: rows,
        unfinished_tasks: 1,
        fully_blocked_tasks: i128::from(runnable == 0),
        stages: 1,
        ..Default::default()
    };
    let replace = |previous: &UsageSums, next: &UsageSums| {
        let mut change = UsageSums::default();
        change.replace(previous, next);
        writer.apply(&change, true);
        reader.sample()
    };
    let first = share(64, 1, 1, 10);
    let sample = replace(&UsageSums::default(), &first);
    assert_eq!(sample.user_memory_bytes, 64 << 20);
    assert_eq!(sample.progress_percentage, Some(50.0));
    assert_eq!(sample.running_percentage, Some(25.0));
    assert!(sample.advanced && sample.scheduled && !sample.fully_blocked);

    // An auxiliary execution adds its own share to the same statement.
    let second = UsageSums {
        tasks_without_activity: 1,
        ..share(32, 0, 2, 5)
    };
    let sample = replace(&UsageSums::default(), &second);
    assert_eq!(sample.user_memory_bytes, 96 << 20);
    assert_eq!(sample.work.processed_rows, 15);
    assert!(!sample.fully_blocked, "one Task can still run");
    assert_eq!(sample.running_percentage, None);
    assert_eq!(sample.progress_percentage, Some(50.0));

    let sample = replace(&first, &share(16, 0, 2, 12));
    assert!(sample.fully_blocked);
    assert_eq!(sample.user_memory_bytes, 48 << 20);
    assert_eq!(sample.peak_user_memory_bytes, 96 << 20);
    assert_eq!(sample.work.processed_rows, 17);

    let unscheduled = UsageSums {
        stages: 1,
        unscheduled_stages: 1,
        ..Default::default()
    };
    let sample = replace(&UsageSums::default(), &unscheduled);
    assert!(!sample.scheduled && sample.progress_percentage.is_none());
}

/// `awaited` and the counters that arrive with it change together.
fn report(rows: i128, awaited: i128) -> UsageSums {
    UsageSums {
        scanned_rows: rows,
        processed_rows: rows,
        awaited_tasks: awaited,
        ..Default::default()
    }
}

#[test]
fn a_page_reading_is_fixed_by_whichever_comes_last() {
    let page = |reader: &super::StatementUsageReader| {
        let (sample, fixed) = reader.page_sample();
        (sample.query.scanned_rows, fixed)
    };
    // The last stop report arrives after settlement.
    let writer = StatementUsageWriter::new();
    let reader = writer.reader();
    writer.apply(&report(100, 2), true);
    writer.apply(&report(10, -1), true);
    assert_eq!(writer.settle().work.processed_rows, 110);
    assert_eq!(page(&reader), (110, false));
    writer.apply(&report(5, 0), true);
    assert_eq!(page(&reader), (115, false));
    writer.apply(&report(1, -1), true);
    assert_eq!(page(&reader), (116, true));
    // Quotas and diagnostics still take what a page no longer shows.
    writer.apply(&report(50, 0), false);
    assert_eq!(page(&reader), (116, true));
    assert_eq!(reader.sample().query.scanned_rows, 166);

    // Nothing is awaited between two executions, which completes nothing.
    let writer = StatementUsageWriter::new();
    let reader = writer.reader();
    writer.apply(&report(0, 1), true);
    writer.apply(&report(7, -1), true);
    assert_eq!(page(&reader), (7, false));
    writer.apply(&report(0, 1), true);
    writer.apply(&report(3, -1), true);
    assert_eq!(writer.settle().query.scanned_rows, 10);
    assert_eq!(page(&reader), (10, true));

    let unused = StatementUsageWriter::new();
    unused.settle();
    assert_eq!(page(&unused.reader()), (0, true));
}
