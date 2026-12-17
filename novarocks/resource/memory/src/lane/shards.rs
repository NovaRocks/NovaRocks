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

//! Owner-level observation access, atomically published as a complete group.
// Design: ADR-0197 (docs/adr/ADR-0197-observation-owner-shards-and-coverage-shadow.md)
use super::{
    CoverageError, LANE_SHARDS, Lane, ProductionState, RecordRef, RecordSnapshot,
    ResponsibilityClass,
};
use crate::sync::Arc;
/// One failed group creation advances this many draining records.
pub const OBSERVATION_CATCH_UP_BUDGET: usize = 256;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CoverageGap {
    ObservationExhausted,
}
#[derive(Clone, Debug)]
pub struct LaneShards(Arc<ShardsState>);
#[derive(Debug)]
enum ShardsState {
    Covered([Lane; LANE_SHARDS]),
    Uncovered(CoverageGap),
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShardSnapshot {
    pub reference: RecordRef,
    pub record: RecordSnapshot,
    pub production: ProductionState,
    pub class: ResponsibilityClass,
}
/// Independently sampled facts, not a simultaneous heap snapshot. Record
/// identities confer no access responsibility after their owner is released.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShardsSnapshot {
    pub coverage: Result<(), CoverageGap>,
    pub records: [Option<ShardSnapshot>; LANE_SHARDS],
    pub tagged_bytes: i128,
    pub r1_small_bytes: i128,
    pub outstanding: i128,
    pub slot_pins: u64,
}
impl LaneShards {
    #[cfg(not(loom))]
    pub(crate) fn new_service(metadata_bytes: &Arc<crate::sync::AtomicU64>) -> Self {
        let prepare = || -> Result<_, CoverageError> {
            let mut lanes = Vec::with_capacity(LANE_SHARDS);
            for _ in 0..LANE_SHARDS {
                lanes.push(Lane::new_service(metadata_bytes)?);
            }
            Ok(ShardsState::Covered(
                lanes.try_into().expect("complete service shard group"),
            ))
        };
        let owner = prepare().or_else(|_| {
            super::global_store().reclaim(OBSERVATION_CATCH_UP_BUDGET);
            prepare()
        });
        match owner {
            Ok(covered) => Self(Arc::new(covered)),
            Err(_) => Self::uncovered(CoverageGap::ObservationExhausted),
        }
    }

    /// Preserve a service coverage gap without borrowing an ambient owner.
    pub fn uncovered(gap: CoverageGap) -> Self {
        Self(Arc::new(ShardsState::Uncovered(gap)))
    }

    pub fn coverage(&self) -> Result<(), CoverageGap> {
        match &*self.0 {
            ShardsState::Covered(_) => Ok(()),
            ShardsState::Uncovered(gap) => Err(*gap),
        }
    }
    #[cfg(not(loom))]
    fn selected(&self) -> Option<&Lane> {
        match &*self.0 {
            ShardsState::Covered(lanes) => {
                Some(&lanes[crate::attribution::tls::current_shard() % LANE_SHARDS])
            }
            ShardsState::Uncovered(_) => None,
        }
    }
    /// Runs one synchronous step; unavailable coverage shadows the ambient.
    #[cfg(not(loom))]
    pub fn run<T>(&self, step: impl FnOnce() -> T) -> T {
        match self.selected() {
            Some(lane) => lane.run_or_shadow(step),
            None => crate::attribution::scope::run_shadowed(step),
        }
    }
    /// Runs process-owned work with its service lanes even when the caller is
    /// inside an ordinary query Work scope. Only the original service
    /// owner should use this boundary.
    #[cfg(not(loom))]
    pub fn run_service<T>(&self, step: impl FnOnce() -> T) -> T {
        crate::attribution::tls::without_memory(|| self.run(step))
    }
    #[cfg(not(loom))]
    pub fn run_observed<T>(
        &self,
        observation: &mut crate::attribution::scope::OwnerStepObservation,
        step: impl FnOnce() -> T,
    ) -> T {
        match self.selected() {
            Some(lane) => lane.run_or_shadow_observed(observation, step),
            None => crate::attribution::scope::run_shadowed_observed(observation, step),
        }
    }
    #[cfg(not(loom))]
    pub fn explicit_owner(&self) -> crate::attribution::explicit::ExplicitOwner {
        match self.selected() {
            Some(lane) => crate::attribution::explicit::ExplicitOwner::new(lane.clone()),
            None => crate::attribution::explicit::ExplicitOwner::uncovered(),
        }
    }
    pub fn stop_producing(&self) -> Result<(), CoverageError> {
        let ShardsState::Covered(lanes) = &*self.0 else {
            return Ok(());
        };
        // Seal the complete group even when an earlier shard is still active.
        for lane in lanes {
            lane.seal();
        }
        if lanes.iter().any(|lane| lane.record().scope_active()) {
            return Err(CoverageError::ScopeRefused);
        }
        for lane in lanes {
            lane.stop_producing()?;
        }
        Ok(())
    }
    pub fn snapshot(&self) -> ShardsSnapshot {
        let mut snapshot = ShardsSnapshot {
            coverage: self.coverage(),
            records: [None; LANE_SHARDS],
            tagged_bytes: 0,
            r1_small_bytes: 0,
            outstanding: 0,
            slot_pins: 0,
        };
        if let ShardsState::Covered(lanes) = &*self.0 {
            for (output, lane) in snapshot.records.iter_mut().zip(lanes) {
                let record = lane.record().snapshot();
                snapshot.tagged_bytes += i128::from(record.tagged_bytes);
                snapshot.r1_small_bytes += i128::from(record.r1_small_bytes);
                snapshot.outstanding += i128::from(record.outstanding);
                snapshot.slot_pins += u64::from(record.slot_pins);
                *output = Some(ShardSnapshot {
                    reference: lane.reference(),
                    record,
                    production: lane.production_state(),
                    class: lane.responsibility_class(),
                });
            }
        }
        snapshot
    }
}
