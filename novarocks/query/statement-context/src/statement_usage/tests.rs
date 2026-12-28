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

//! Public readings round CPU time. These tests also check the exact nanoseconds
//! retained after each update and the allocation shared by readers and writers.

use super::StatementUsageWriter;
use novarocks_query_admission::{Usage, UsageSource};
use std::sync::atomic::Ordering;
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
        assert_eq!(writer.0.cpu_time_nanos.load(Ordering::Relaxed), total);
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
        let (large, small) = if cpu_first {
            (&writer.0.cpu_time_nanos, &writer.0.physical_input_bytes)
        } else {
            (&writer.0.physical_input_bytes, &writer.0.cpu_time_nanos)
        };
        assert_eq!(large.load(Ordering::Relaxed), u64::MAX);
        assert_eq!(small.load(Ordering::Relaxed), 17);
        if cpu_first {
            assert_eq!(reader.read().cpu_time_millis, 18_446_744_073_710);
        } else {
            assert_eq!(reader.read().physical_input_bytes, u64::MAX);
        }
        add(1, u64::MAX - 17);
        assert_eq!(large.load(Ordering::Relaxed), u64::MAX);
        assert_eq!(small.load(Ordering::Relaxed), u64::MAX);
        add(0, 1);
        assert_eq!(large.load(Ordering::Relaxed), u64::MAX);
        assert_eq!(small.load(Ordering::Relaxed), u64::MAX);
    }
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
    let totals = allocation.upgrade().unwrap();
    assert_eq!(totals.cpu_time_nanos.load(Ordering::Relaxed), 1_200_000);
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
    drop(totals);
    drop(reader);
    assert!(allocation.upgrade().is_none());
}
