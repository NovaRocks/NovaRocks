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

use super::*;
use crate::runtime::task_measurements::{TaskExecutionMeasurements, measure_cpu};

#[test]
fn thread_clock_conversion_checks_both_units_and_the_sum() {
    assert_eq!(cpu_nanos(0, 0).unwrap(), 0);
    assert_eq!(cpu_nanos(18_446_744_073, 709_551_615).unwrap(), u64::MAX);
    for (seconds, nanos) in [
        (-1, 0),
        (0, -1),
        (1, 1_000_000_000),
        (18_446_744_073, 709_551_616),
        (18_446_744_074, 0),
    ] {
        assert!(cpu_nanos(seconds, nanos).is_err());
    }
}

#[test]
fn equal_readings_are_valid_but_a_reversal_cannot_replace_the_total() {
    let task = TaskExecutionMeasurements::default();
    task.set_cpu_readings([Some(2), Some(7), Some(7), Some(7), Some(7), Some(6)]);
    for _ in 0..2 {
        measure_cpu(Some(&task), || ()).1.unwrap();
        assert_eq!(task.snapshot().cpu_time_nanos, Some(5));
    }
    assert!(measure_cpu(Some(&task), || ()).1.is_err());
    assert_eq!(task.snapshot().cpu_time_nanos, Some(5));
}

#[test]
fn concurrent_segments_on_different_threads_share_one_checked_task_total() {
    let task = TaskExecutionMeasurements::default();
    // Every thread must have read its start before any can read its end.
    task.set_cpu_readings([Some(100); 4].into_iter().chain([Some(111); 4]));
    let gate = std::sync::Barrier::new(4);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                measure_cpu(Some(&task), || gate.wait()).1.unwrap();
            });
        }
    });
    assert_eq!(task.snapshot().cpu_time_nanos, Some(44));
    assert!(task.add_cpu_time_for_test(u64::MAX).is_err());
    assert_eq!(task.snapshot().cpu_time_nanos, Some(44));
}

#[test]
fn only_the_measured_thread_pays_for_computation() {
    fn compute() -> u64 {
        let start = thread_cpu_nanos().unwrap();
        let mut value = 1_u64;
        for i in 1..=5_000_000 {
            value = std::hint::black_box(value.rotate_left(5).wrapping_mul(i));
        }
        thread_cpu_nanos().unwrap() - start
    }

    let task = TaskExecutionMeasurements::default();
    let before = thread_cpu_nanos().unwrap();
    let (inner, timing) = measure_cpu(Some(&task), compute);
    let outer = thread_cpu_nanos().unwrap() - before;
    timing.unwrap();
    let charged = task.snapshot().cpu_time_nanos.unwrap();
    assert!(inner > 0 && inner <= charged && charged <= outer);

    // Hold the other thread until the measured invocation starts, then block
    // here until the other thread completes the same computation.
    let gate = std::sync::Barrier::new(2);
    let other = std::thread::scope(|scope| {
        let worker = scope.spawn(|| {
            gate.wait();
            compute()
        });
        let (other, timing) = measure_cpu(Some(&task), || {
            gate.wait();
            worker.join().unwrap()
        });
        timing.unwrap();
        other
    });
    let blocked = task.snapshot().cpu_time_nanos.unwrap() - charged;
    eprintln!(
        "thread CPU ns: inner={inner} charged={charged} outer={outer} blocked={blocked} other={other}"
    );
    assert!(blocked < other);
}
