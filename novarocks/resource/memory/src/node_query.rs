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

//! Process-local constraint shared by the original Works of one logical query.

use crate::error::{CapacityError, NodeQueryRefusal};
use crate::ids::{AccountId, ExternalRef};
use crate::sync::{Arc, Mutex, Weak};
use std::collections::BTreeMap;

// Design: ADR-0298 (docs/adr/ADR-0298-bind-trino-session-properties-to-role-and-query-owners.md)
/// The BE's immutable administrator limit and the original optional session request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NodeQueryMemoryLimit {
    administrator_bytes: u64,
    requested_bytes: Option<u64>,
}

impl NodeQueryMemoryLimit {
    pub const fn new(administrator_bytes: u64, requested_bytes: Option<u64>) -> Self {
        Self {
            administrator_bytes,
            requested_bytes,
        }
    }

    pub const fn requested_bytes(self) -> Option<u64> {
        self.requested_bytes
    }

    pub const fn effective_bytes(self) -> u64 {
        match self.requested_bytes {
            Some(request) if request < self.administrator_bytes => request,
            _ => self.administrator_bytes,
        }
    }

    pub(crate) const fn administrator_bytes(self) -> u64 {
        self.administrator_bytes
    }
}

#[derive(Debug)]
struct Entry {
    generation: u64,
    quota: Weak<NodeQueryQuota>,
}

#[derive(Debug, Default)]
pub(crate) struct NodeQueryRegistry(Mutex<BTreeMap<ExternalRef, Entry>>);

impl NodeQueryRegistry {
    pub(crate) fn bind(
        registry: &Arc<Self>,
        query: ExternalRef,
        limit: NodeQueryMemoryLimit,
        reservation_slots: usize,
        next_generation: impl FnOnce() -> Result<u64, CapacityError>,
    ) -> Result<Arc<NodeQueryQuota>, CapacityError> {
        let mut entries = registry.0.lock().unwrap();
        if let Some(quota) = entries.get(&query).and_then(|entry| entry.quota.upgrade()) {
            // Never release a quota reference under the index lock.
            drop(entries);
            if quota.limit != limit {
                return Err(CapacityError::Invalid {
                    detail: "node query memory request differs from the original frozen request",
                });
            }
            return Ok(quota);
        }
        let generation = next_generation()?;
        let quota = Arc::new(NodeQueryQuota {
            query,
            generation,
            limit,
            reservation_slots,
            registry: Arc::downgrade(registry),
            ledger: Mutex::new(NodeQueryLedger::default()),
        });
        entries.insert(
            query,
            Entry {
                generation,
                quota: Arc::downgrade(&quota),
            },
        );
        Ok(quota)
    }
}

#[derive(Debug)]
pub(crate) struct NodeQueryQuota {
    query: ExternalRef,
    generation: u64,
    limit: NodeQueryMemoryLimit,
    reservation_slots: usize,
    registry: Weak<NodeQueryRegistry>,
    // This is an allocator leaf. Hold it only over integer accounting and
    // Work counter updates, without allocation, logging, or an owner lookup.
    pub(crate) ledger: Mutex<NodeQueryLedger>,
}

#[derive(Debug, Default)]
pub(crate) struct NodeQueryLedger {
    pub(crate) committed: u64,
    reservation_slots: usize,
}

impl NodeQueryQuota {
    pub(crate) const fn limit(&self) -> NodeQueryMemoryLimit {
        self.limit
    }

    pub(crate) fn refusal(
        &self,
        account: AccountId,
        requested: u64,
        growth: u64,
        committed: u64,
    ) -> NodeQueryRefusal {
        NodeQueryRefusal {
            query: self.query,
            account,
            requested,
            required_growth: growth,
            committed,
            limit: self.limit.effective_bytes(),
        }
    }

    pub(crate) fn take_reservation_slot(&self) -> bool {
        let mut ledger = self
            .ledger
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if ledger.reservation_slots == self.reservation_slots {
            return false;
        }
        ledger.reservation_slots += 1;
        true
    }

    pub(crate) fn release_reservation_slot(&self) {
        let mut ledger = self
            .ledger
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        ledger.reservation_slots -= 1;
    }
}

impl Drop for NodeQueryQuota {
    fn drop(&mut self) {
        if let Some(registry) = self.registry.upgrade() {
            let mut entries = registry.0.lock().unwrap();
            if entries
                .get(&self.query)
                .is_some_and(|entry| entry.generation == self.generation)
            {
                entries.remove(&self.query);
            }
        }
    }
}
