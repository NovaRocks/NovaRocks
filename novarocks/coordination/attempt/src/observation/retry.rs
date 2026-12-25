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
use novarocks_coordination_types::{ErrorWindow, MonotonicInstant, RetryVerdict};
use std::{num::NonZeroU64, time::Duration};

#[derive(Debug)]
pub(super) struct CoveredRetryBudget {
    errors: ErrorWindow<NodeExecutionObservationFailure>,
    seed: IdSeed,
    worker_process_bits: u128,
}

impl CoveredRetryBudget {
    pub(super) fn new(window: Duration, seed: IdSeed, worker_process_bits: u128) -> Self {
        Self {
            errors: ErrorWindow::new(window),
            seed,
            worker_process_bits,
        }
    }

    pub(super) fn recovered(&mut self) {
        self.errors.recovered();
    }

    pub(super) fn last(&self) -> Option<NodeExecutionObservationFailure> {
        self.errors.streak().map(|streak| streak.last)
    }

    pub(super) fn take_last(&mut self) -> Option<NodeExecutionObservationFailure> {
        self.errors.recovered().map(|streak| streak.last)
    }

    #[cfg(test)]
    pub(super) fn failures(&self) -> u64 {
        self.errors.streak().map_or(0, |streak| streak.count)
    }

    /// The controller admits one break per active generation.
    pub(super) fn failed(
        &mut self,
        generation: NonZeroU64,
        at: MonotonicInstant,
        reason: NodeExecutionObservationFailure,
    ) -> Option<MonotonicInstant> {
        let jitter = self.seed.jitter(self.worker_process_bits, generation.get());
        match self.errors.failed(at, reason, jitter) {
            RetryVerdict::RetryAt(at) => Some(at),
            RetryVerdict::GiveUp => None,
        }
    }
}

#[cfg(test)]
mod tests;
