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

use super::{AT_LEAST_ONE_MILLISECOND, task_duration_ms};

#[test]
fn worker_thread_counts_check_the_resolved_cpu_multiple() {
    use super::task::thread_count;

    assert_eq!(thread_count("2C", 10), Some(20));
    assert_eq!(thread_count("2 C", 10), Some(20));
    assert_eq!(thread_count("2147483647", 10), Some(i32::MAX));
    assert_eq!(thread_count("1073741823C", 2), Some(i32::MAX - 1));
    assert_eq!(thread_count("1073741824C", 2), None);
}

#[test]
fn task_durations_check_the_minimum_before_rounding_and_require_a_local_deadline() {
    for value in [
        "0ms",
        "-1ms",
        "0.999ms",
        "999us",
        "999999ns",
        "1",
        "18446744073709551616ms",
    ] {
        assert_eq!(
            task_duration_ms(value, &AT_LEAST_ONE_MILLISECOND),
            None,
            "{value}"
        );
    }
    for (value, expected) in [
        ("1000000ns", 1),
        ("1000us", 1),
        ("1.5ms", 2),
        ("0.001s", 1),
        ("2m", 120_000),
        ("1h", 3_600_000),
        ("1d", 86_400_000),
    ] {
        assert_eq!(
            task_duration_ms(value, &AT_LEAST_ONE_MILLISECOND),
            Some(expected),
            "{value}"
        );
    }
}
