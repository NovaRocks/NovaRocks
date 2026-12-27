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

//! The window, the minimum failure count and the backoff steps.

use novarocks_coordination_types::{ErrorWindow, MonotonicInstant, RetryVerdict};
use std::time::Duration;

fn at(ms: u64) -> MonotonicInstant {
    MonotonicInstant::from_origin(Duration::from_millis(ms))
}
fn window(ms: u64) -> ErrorWindow<&'static str> {
    ErrorWindow::new(Duration::from_millis(ms))
}
fn retries(verdict: RetryVerdict) -> bool {
    matches!(verdict, RetryVerdict::RetryAt(_))
}

#[test]
fn recovery_returns_the_streak_and_restarts_window_and_backoff() {
    let mut errors = window(60_000);
    for n in 1..=5 {
        assert!(retries(errors.failed(at(n * 1000), "timeout", 0)));
    }
    let streak = errors.recovered().unwrap();
    assert_eq!(
        (streak.first_at, streak.count, streak.last),
        (at(1000), 5, "timeout")
    );
    assert!(errors.recovered().is_none());
    // Far beyond the first window: the new streak starts at this failure.
    assert_eq!(
        errors.failed(at(70_000), "eof", 20),
        RetryVerdict::RetryAt(at(70_100))
    );
    let streak = errors.streak().unwrap();
    assert_eq!(
        (streak.first_at, streak.count, streak.last),
        (at(70_000), 1, "eof")
    );
}

#[test]
fn a_short_window_still_requires_three_failures() {
    let mut errors = window(1);
    assert!(retries(errors.failed(at(0), "eof", 0)));
    assert!(retries(errors.failed(at(5000), "timeout", 0)));
    assert_eq!(errors.failed(at(10_000), "last", 0), RetryVerdict::GiveUp);
    let streak = errors.streak().unwrap();
    assert_eq!((streak.count, streak.last), (3, "last"));
}

#[test]
fn only_another_failure_tests_whether_the_window_has_passed() {
    let mut errors = window(60_000);
    for n in 1..=40 {
        assert!(retries(errors.failed(at(n * 1000), "eof", 0)));
    }
    assert!(retries(errors.failed(at(60_999), "timeout", 0)));
    assert_eq!(errors.streak().unwrap().last, "timeout");
    assert_eq!(errors.failed(at(61_000), "eof", 0), RetryVerdict::GiveUp);
    assert_eq!(errors.streak().unwrap().last, "eof");
}

#[test]
fn backoff_doubles_to_one_second_within_twenty_percent() {
    for (failures, base) in [(1, 100), (2, 200), (3, 400), (4, 800), (5, 1000), (6, 1000)] {
        for (jitter, percent) in [(0, 80), (20, 100), (40, 120), (41, 80)] {
            let mut errors = window(20_000);
            for _ in 1..failures {
                assert!(retries(errors.failed(at(50), "eof", 7)));
            }
            assert_eq!(
                errors.failed(at(50), "eof", jitter),
                RetryVerdict::RetryAt(at(50 + base * percent / 100))
            );
        }
    }
}
