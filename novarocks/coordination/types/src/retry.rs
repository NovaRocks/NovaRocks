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

//! One rule for how long consecutive transient failures may last.
//!
//! The rule neither reads a clock nor draws randomness. Each user decides what
//! counts as recovery: a status subscription needs fresh progress, a Root read
//! only needs any valid reply.

use crate::MonotonicInstant;
use std::time::Duration;

// As in Trino, a short window must still tolerate two transient failures.
const MIN_FAILURES: u64 = 3;

/// The failures seen since the last recovery.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FailureStreak<F> {
    pub first_at: MonotonicInstant,
    pub count: u64,
    pub last: F,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RetryVerdict {
    RetryAt(MonotonicInstant),
    GiveUp,
}

/// Consecutive failures measured against one configured window.
#[derive(Debug)]
pub struct ErrorWindow<F> {
    window: Duration,
    streak: Option<FailureStreak<F>>,
}

impl<F> ErrorWindow<F> {
    pub const fn new(window: Duration) -> Self {
        Self {
            window,
            streak: None,
        }
    }

    /// Records one failure. Expiry is tested only here, so an attempt that
    /// straddles the end of the window may still recover. The streak survives
    /// `GiveUp` for the caller's diagnostics.
    pub fn failed(&mut self, at: MonotonicInstant, reason: F, jitter: u64) -> RetryVerdict {
        let streak = match self.streak.take() {
            Some(streak) => FailureStreak {
                count: streak.count + 1,
                last: reason,
                ..streak
            },
            None => FailureStreak {
                first_at: at,
                count: 1,
                last: reason,
            },
        };
        let count = streak.count;
        let elapsed = at.saturating_duration_since(streak.first_at);
        self.streak = Some(streak);
        if count >= MIN_FAILURES && elapsed >= self.window {
            return RetryVerdict::GiveUp;
        }
        let base = (100_u64 << (count - 1).min(4)).min(1000);
        let percent = 80 + jitter % 41;
        RetryVerdict::RetryAt(at.saturating_add(Duration::from_millis(base * percent / 100)))
    }

    /// Ends the streak and returns it for the recovery diagnostic.
    pub fn recovered(&mut self) -> Option<FailureStreak<F>> {
        self.streak.take()
    }

    pub const fn streak(&self) -> Option<&FailureStreak<F>> {
        self.streak.as_ref()
    }
}
