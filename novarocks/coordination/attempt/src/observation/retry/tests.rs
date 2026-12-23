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

//! Exercise both boundaries of the failure window and its private backoff state.
use super::*;
use NodeExecutionObservationFailure as Loss;
const EOF: Loss = Loss::Transport("eof");
const TIMEOUT: Loss = Loss::Transport("opening_timeout");
fn generation(n: u64) -> NonZeroU64 {
    NonZeroU64::new(n).unwrap()
}
fn at(ms: u64) -> MonotonicInstant {
    MonotonicInstant::from_origin(Duration::from_millis(ms))
}
fn budget(ms: u64) -> CoveredRetryBudget {
    CoveredRetryBudget::new(Duration::from_millis(ms), IdSeed::new(100, 1), 77)
}

#[test]
fn recovery_clears_the_entire_streak_and_restarts_backoff() {
    let mut b = budget(60000);
    for i in 1..=5 {
        assert!(b.failed(generation(i), at(i * 1000), TIMEOUT).is_some());
    }
    assert_eq!(b.streak.as_ref().unwrap().first_at, at(1000));
    b.recovered();
    assert!(b.streak.is_none());
    let until = b.failed(generation(6), at(70000), EOF).unwrap();
    assert!((at(70080)..=at(70120)).contains(&until));
    assert_eq!(b.streak.as_ref().unwrap().first_at, at(70000));
    assert_eq!(b.last(), Some(EOF));
    assert_eq!(b.failures(), 1);
}

#[test]
fn a_short_window_still_requires_three_failures() {
    let mut b = budget(1);
    assert!(b.failed(generation(1), at(0), EOF).is_some());
    assert!(b.failed(generation(2), at(5000), TIMEOUT).is_some());
    assert!(b.failed(generation(3), at(10000), EOF).is_none());
    assert_eq!(b.last(), Some(EOF));
    assert_eq!(b.failures(), 3);
}

#[test]
fn elapsed_time_is_checked_only_when_another_failure_arrives() {
    let mut b = budget(60000);
    for n in 1..=40 {
        assert!(b.failed(generation(n), at(n * 1000), EOF).is_some());
    }
    assert!(b.failed(generation(41), at(60999), TIMEOUT).is_some());
    assert_eq!(b.last(), Some(TIMEOUT));
    assert!(b.failed(generation(42), at(61000), EOF).is_none());
    assert_eq!(b.last(), Some(EOF));
}
#[test]
fn deterministic_exponential_backoff_includes_the_original_twenty_percent_jitter() {
    let mut left = budget(20);
    let mut right = budget(20);
    for value in 1..=12 {
        let generation = generation(value);
        let result = left.failed(generation, at(50), EOF);
        assert_eq!(result, right.failed(generation, at(50), EOF));
        let Some(until) = result else {
            panic!("unexhausted budget");
        };
        let delay = until.saturating_duration_since(at(50)).as_millis();
        let base = (100_u128 << (value - 1).min(4)).min(1000);
        assert!((base * 80 / 100..=base * 120 / 100).contains(&delay));
    }
    // Frozen inputs select the exact original 80/100/120 percent endpoints.
    // Selection happened offline; every test transition uses the public seed
    // and the original retry owner, without setting its private failure count.
    let endpoints = [
        (1_u64, 100_u64, [51_u128, 98, 10]),
        (2_u64, 200_u64, [26_u128, 11, 2]),
        (3_u64, 400_u64, [1_u128, 14, 9]),
        (4_u64, 800_u64, [8_u128, 80, 17]),
        (5_u64, 1000_u64, [6_u128, 2, 9]),
        (6_u64, 1000_u64, [24_u128, 136, 1]),
    ];
    for (failures, base, seeds) in endpoints {
        for (seed, percent) in seeds.into_iter().zip([80_u64, 100, 120]) {
            let seed = IdSeed::new(seed, 1);
            assert_eq!(seed.jitter(77, failures) % 41, percent - 80);
            let mut original = CoveredRetryBudget::new(Duration::from_secs(20), seed, 77);
            for value in 1..=failures {
                let current = generation(value);
                let result = original.failed(current, at(50), EOF);
                assert!(result.is_some());
                if value == failures {
                    assert_eq!(result, Some(at(50 + base * percent / 100)),);
                }
            }
            assert_eq!(original.failures(), failures);
        }
    }
}
