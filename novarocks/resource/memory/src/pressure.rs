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

//! Physical pressure on one Worker process. The host owns sampling, the pool,
//! purge calls and the time of the last actual submission.

use std::time::{Duration, Instant};

use crate::{observe::AllocatorSample, protection::WorkerMemoryLayout};

/// One epoch attempt and the adjacent pool and cache observations. A missing
/// value means that particular counter was unavailable. The host supplies
/// Some(0) for a disabled cache. Accounted bytes already include residuals.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PressureSample {
    pub allocator: AllocatorSample,
    pub accounted_bytes: Option<i64>,
    pub residual_bytes: Option<i64>,
    pub outstanding_growth_bytes: Option<u64>,
    pub cache_tagged_bytes: Option<i128>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InitialReading {
    Unavailable,
    Direct,
    Purge,
}

/// Only the first resident reading drives reclamation. Refreshing after a
/// purge never triggers a second purge in the same cycle.
pub fn classify(layout: WorkerMemoryLayout, before: &PressureSample) -> InitialReading {
    match before.allocator.resident_bytes() {
        None => InitialReading::Unavailable,
        Some(bytes) if 10 * u128::from(bytes) >= 9 * u128::from(layout.process_bound_bytes()) => {
            InitialReading::Purge
        }
        Some(_) => InitialReading::Direct,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PurgeError {
    SystemAllocator,
    Mallctl(i32),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PurgeOutcome {
    NotRequested,
    Failed(PurgeError),
    /// The call succeeded, even if J did not decrease or the new epoch
    /// failed. The second sample records that separate observation.
    Succeeded(PressureSample),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PressureStage {
    Initial,
    AfterPurge,
}

/// A complete decision can be published without rereading any live counters.
/// Only the Worker can establish whether a permitted submission took place.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PressureDecision {
    pub layout: WorkerMemoryLayout,
    pub before: PressureSample,
    pub purge: PurgeOutcome,
    pub selected_stage: Option<PressureStage>,
    pub cache_deduction_bytes: Option<u64>,
    pub previous_target_bytes: u64,
    pub target_bytes: Option<u64>,
    pub effective_capacity_bytes: u64,
    pub since_last_submission: Option<Duration>,
    /// Fresh post-purge J if this cycle may initiate process protection.
    pub protection_resident_bytes: Option<u64>,
}

impl PressureDecision {
    pub fn next_previous_target_bytes(&self) -> u64 {
        self.target_bytes.unwrap_or(self.effective_capacity_bytes)
    }

    /// Most recent sample attempt for diagnostics, including any read errors.
    pub fn latest_sample(&self) -> &PressureSample {
        match &self.purge {
            PurgeOutcome::Succeeded(after) => after,
            _ => &self.before,
        }
    }
}

fn target(
    layout: WorkerMemoryLayout,
    sample: &PressureSample,
    cache_deduction: u64,
) -> Option<u64> {
    // Subtract unmaterialized growth once from the signed total. Independent
    // publication can temporarily leave Q negative or smaller than F.
    let actual =
        (i128::from(sample.accounted_bytes?) - i128::from(sample.outstanding_growth_bytes?)).max(0);
    let outside =
        (i128::from(sample.allocator.active_bytes()?) - actual - i128::from(cache_deduction))
            .max(0);
    let excess = (outside - i128::from(layout.headroom_bytes())).max(0);
    Some(layout.pool_capacity_bytes().saturating_sub(excess as u64))
}

/// Recompute from the fixed layout. A missing correction resets confirmation
/// to the current capacity. Protection depends only on a new resident sample
/// after a successful purge and on the time since the last actual submission.
// Design: ADR-0345 (docs/adr/ADR-0345-park-growing-tasks-and-protect-the-worker-process.md)
pub fn decide(
    layout: WorkerMemoryLayout,
    capacity_bytes: u64,
    previous_target_bytes: u64,
    last_submission: Option<Instant>,
    now: Instant,
    before: PressureSample,
    purge: PurgeOutcome,
) -> PressureDecision {
    let (selected_stage, sample) = match (classify(layout, &before), &purge) {
        (InitialReading::Direct, PurgeOutcome::NotRequested) => {
            (Some(PressureStage::Initial), Some(&before))
        }
        (InitialReading::Purge, PurgeOutcome::Succeeded(after)) => {
            (Some(PressureStage::AfterPurge), Some(after))
        }
        _ => (None, None),
    };
    let cache_deduction_bytes = sample.and_then(|s| {
        Some(
            s.cache_tagged_bytes?
                .clamp(0, i128::from(layout.cache_budget_bytes())) as u64,
        )
    });
    let target_bytes = sample.and_then(|s| target(layout, s, cache_deduction_bytes?));
    let effective_capacity_bytes =
        target_bytes.map_or(capacity_bytes, |t| t.min(previous_target_bytes));
    let since_last_submission = last_submission.map(|last| now.saturating_duration_since(last));
    let protection_resident_bytes = match selected_stage {
        Some(PressureStage::AfterPurge)
            if since_last_submission
                .is_none_or(|elapsed| elapsed >= Duration::from_millis(500)) =>
        {
            sample
                .and_then(|s| s.allocator.resident_bytes())
                .filter(|&j| j >= layout.process_bound_bytes())
        }
        _ => None,
    };
    PressureDecision {
        layout,
        before,
        purge,
        selected_stage,
        cache_deduction_bytes,
        previous_target_bytes,
        target_bytes,
        effective_capacity_bytes,
        since_last_submission,
        protection_resident_bytes,
    }
}

#[cfg(test)]
mod tests;
