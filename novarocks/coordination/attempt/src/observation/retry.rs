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

//! Back off across consecutive stream failures. Only a fresh marker proves recovery.

use crate::{error::NodeExecutionObservationFailure, ids::IdSeed};
use novarocks_coordination_types::MonotonicInstant;
use std::{num::NonZeroU64, time::Duration};

// As in Trino, a short window must still tolerate two transient failures.
const MIN_FAILURES: u64 = 3;

#[derive(Debug)]
struct FailureStreak {
    first_at: MonotonicInstant,
    count: u64,
    last: NodeExecutionObservationFailure,
}

#[derive(Debug)]
pub(super) struct CoveredRetryBudget {
    window: Duration,
    streak: Option<FailureStreak>,
    seed: IdSeed,
    worker_process_bits: u128,
}

impl CoveredRetryBudget {
    pub(super) fn new(window: Duration, seed: IdSeed, worker_process_bits: u128) -> Self {
        Self {
            window,
            streak: None,
            seed,
            worker_process_bits,
        }
    }

    pub(super) fn recovered(&mut self) {
        self.streak = None;
    }

    pub(super) fn last(&self) -> Option<NodeExecutionObservationFailure> {
        self.streak.as_ref().map(|s| s.last)
    }

    pub(super) fn take_last(&mut self) -> Option<NodeExecutionObservationFailure> {
        self.streak.take().map(|streak| streak.last)
    }

    #[cfg(test)]
    pub(super) fn failures(&self) -> u64 {
        self.streak.as_ref().map_or(0, |s| s.count)
    }

    /// The controller admits one break per active generation. An open that
    /// straddles the window may still recover: only a new failure tests expiry.
    pub(super) fn failed(
        &mut self,
        generation: NonZeroU64,
        at: MonotonicInstant,
        reason: NodeExecutionObservationFailure,
    ) -> Option<MonotonicInstant> {
        let streak = self.streak.get_or_insert(FailureStreak {
            first_at: at,
            count: 0,
            last: reason,
        });
        streak.count += 1;
        streak.last = reason;
        if streak.count >= MIN_FAILURES
            && at.saturating_duration_since(streak.first_at) >= self.window
        {
            return None;
        }
        let base = (100_u64 << (streak.count - 1).min(4)).min(1000);
        let percent = 80 + self.seed.jitter(self.worker_process_bits, generation.get()) % 41;
        Some(at.saturating_add(Duration::from_millis(base * percent / 100)))
    }
}

#[cfg(test)]
mod tests;
