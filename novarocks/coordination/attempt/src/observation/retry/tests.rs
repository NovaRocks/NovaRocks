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

//! The subscription supplies its own seed to the shared window rule.
use super::*;
const EOF: NodeExecutionObservationFailure = NodeExecutionObservationFailure::Transport("eof");
fn generation(n: u64) -> NonZeroU64 {
    NonZeroU64::new(n).unwrap()
}
fn at(ms: u64) -> MonotonicInstant {
    MonotonicInstant::from_origin(Duration::from_millis(ms))
}

#[test]
fn backoff_is_a_fixed_function_of_the_original_seed_and_generation() {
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
