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

//! A service lane retains one observation record and its metadata.
use super::{CoverageError, RecordOwner, RecordRef, ResponsibilityClass};
use crate::sync::{Arc, AtomicU64, Ordering};

#[derive(Debug)]
struct LaneShared {
    record: RecordOwner,
    service_metadata_bytes: Arc<AtomicU64>,
}
// One shared observation payload, independent of the Arc implementation.
const SERVICE_LANE_METADATA_BYTES: u64 = std::mem::size_of::<LaneShared>() as u64;
#[derive(Clone, Debug)]
pub struct Lane(Arc<LaneShared>);
impl Lane {
    #[cfg(not(loom))]
    pub(super) fn new_service(metadata_bytes: &Arc<AtomicU64>) -> Result<Self, CoverageError> {
        let record = super::RecordStorePin::Global.acquire(
            0,
            ResponsibilityClass::Service,
            super::RecordRegion::Observation,
        )?;
        let lane = Self(Arc::new(LaneShared {
            record,
            service_metadata_bytes: metadata_bytes.clone(),
        }));
        metadata_bytes.fetch_add(SERVICE_LANE_METADATA_BYTES, Ordering::Relaxed);
        Ok(lane)
    }
    pub fn reference(&self) -> RecordRef {
        self.0.record.reference()
    }
    pub fn record(&self) -> &super::LaneRecord {
        self.0.record.record()
    }
    pub fn seal(&self) {
        self.record().seal();
    }
    pub(crate) fn enter(&self) -> bool {
        let entered = self.record().enter();
        if !entered {
            self.store().faults.scope_refused();
        }
        entered
    }
    pub(crate) fn leave(&self) {
        self.record().leave();
    }
    pub fn stop_producing(&self) -> Result<(), CoverageError> {
        self.seal();
        if self.record().scope_active() {
            return Err(CoverageError::ScopeRefused);
        }
        self.record().stop();
        Ok(())
    }
    pub fn production_state(&self) -> super::ProductionState {
        self.record().production_state()
    }
    pub fn responsibility_class(&self) -> ResponsibilityClass {
        self.record().responsibility_class()
    }
    pub(crate) fn store(&self) -> &super::RecordStore {
        self.0.record.store()
    }
    pub fn live_bytes(&self) -> u64 {
        let record = self.record();
        let sum = i128::from(record.tagged.load(Ordering::Acquire))
            + i128::from(record.r1_small.load(Ordering::Acquire));
        sum.max(0) as u64
    }
}
impl Drop for LaneShared {
    fn drop(&mut self) {
        self.service_metadata_bytes
            .fetch_sub(SERVICE_LANE_METADATA_BYTES, Ordering::Relaxed);
    }
}
