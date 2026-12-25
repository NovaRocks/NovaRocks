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
//! The Worker-wide receive window setting, change listener and counters that
//! every receive endpoint reports to. It never keeps an endpoint alive.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use novarocks_execution_types::ExchangeStreamIdentity;
use novarocks_execution_types::ordered_retained_stream::exchange::ExchangeStreamFacts;
use novarocks_memory::lane::LaneShards;

use super::ExchangeReceiveEndpoint;
use crate::runtime::exchange_slots::ExchangeSlotError;
use crate::runtime::execution_runtime::ExchangeFlowLimits;
use crate::runtime::task::io::exchange_unit::{
    ExchangeStreamObservation, ExchangeUnitStateListener,
};

pub(in crate::runtime) struct FactoryCore {
    endpoints: Mutex<HashMap<usize, Weak<ExchangeReceiveEndpoint>>>,
    stale_endpoints: AtomicBool,
    listener: OnceLock<Arc<dyn ExchangeUnitStateListener>>,
    observation: Option<LaneShards>,
    pub(in crate::runtime) limits: ExchangeFlowLimits,
    pub(in crate::runtime) replayed_items: AtomicU64,
    pub(in crate::runtime) floor_grants: AtomicU64,
    pub(in crate::runtime) reserved_heads: AtomicU64,
    pub(in crate::runtime) data_calls: AtomicU64,
    pub(in crate::runtime) data_units: AtomicU64,
    pub(in crate::runtime) data_wire_bytes: AtomicU64,
    pub(in crate::runtime) credit_publications: AtomicU64,
}

impl FactoryCore {
    /// Protocol metadata outlives its Task, so the process pays for it.
    pub(super) fn run_service<T>(&self, step: impl FnOnce() -> T) -> T {
        match &self.observation {
            Some(observation) => observation.run_service(step),
            None => step(),
        }
    }

    /// The caller has released the endpoint lock: the listener takes its own.
    pub(super) fn publish(&self, stream: ExchangeStreamIdentity, facts: ExchangeStreamFacts) {
        if let Some(listener) = self.listener.get() {
            listener.changed(ExchangeStreamObservation { stream, facts });
        }
    }

    pub(super) fn observe(&self, endpoint: &Arc<ExchangeReceiveEndpoint>) {
        let mut endpoints = self.endpoints.lock().expect("exchange endpoint roster");
        self.run_service(|| {
            if self.stale_endpoints.swap(false, Ordering::AcqRel) {
                endpoints.retain(|_, endpoint| endpoint.strong_count() != 0);
            }
            endpoints.insert(Arc::as_ptr(endpoint) as usize, Arc::downgrade(endpoint));
        });
    }

    /// Called from the endpoint's own destruction, possibly while a snapshot
    /// holds the roster and drops the last upgraded reference.
    pub(super) fn forget(&self, endpoint: *const ExchangeReceiveEndpoint) {
        if let Ok(mut endpoints) = self.endpoints.try_lock() {
            endpoints.remove(&(endpoint as usize));
        } else {
            self.stale_endpoints.store(true, Ordering::Release);
        }
    }
}

/// Builds receive endpoints for one execution runtime. Clones share its
/// listener and counters.
#[derive(Clone)]
pub struct ExchangeEndpointFactory {
    pub(super) core: Arc<FactoryCore>,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ExchangeFlowSnapshot {
    pub live_instances: usize,
    pub closed_instances: usize,
    pub preparing: usize,
    pub decoding: usize,
    pub pending_demands: usize,
    pub replayed_items: u64,
    pub granted_not_received_bytes: u64,
    pub received_not_claimed_bytes: u64,
    pub window_bytes_per_receiver: u64,
    pub max_instance_window_used_bytes: u64,
    pub floor_grants: u64,
    pub reserved_heads: u64,
    pub data_calls: u64,
    pub data_units: u64,
    pub data_wire_bytes: u64,
    pub credit_publications: u64,
}

impl Default for ExchangeEndpointFactory {
    fn default() -> Self {
        Self::new(ExchangeFlowLimits::default(), None)
    }
}

impl std::fmt::Debug for ExchangeEndpointFactory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ExchangeEndpointFactory")
    }
}

impl ExchangeEndpointFactory {
    pub fn new(limits: ExchangeFlowLimits, observation: Option<LaneShards>) -> Self {
        Self {
            core: Arc::new(FactoryCore {
                endpoints: Mutex::default(),
                stale_endpoints: AtomicBool::new(false),
                listener: OnceLock::new(),
                observation,
                limits,
                replayed_items: AtomicU64::new(0),
                floor_grants: AtomicU64::new(0),
                reserved_heads: AtomicU64::new(0),
                data_calls: AtomicU64::new(0),
                data_units: AtomicU64::new(0),
                data_wire_bytes: AtomicU64::new(0),
                credit_publications: AtomicU64::new(0),
            }),
        }
    }

    /// Install the change listener before the first page of stream states is
    /// read, so no change falls between the page and the listener.
    pub fn set_listener(
        &self,
        listener: Arc<dyn ExchangeUnitStateListener>,
    ) -> Result<(), ExchangeSlotError> {
        self.core
            .listener
            .set(listener)
            .map_err(|_| ExchangeSlotError::ListenerAlreadyInstalled)
    }

    pub fn try_flow_snapshot(&self) -> Option<ExchangeFlowSnapshot> {
        let core = &self.core;
        let mut endpoints = core.endpoints.try_lock().ok()?;
        endpoints.retain(|_, endpoint| endpoint.strong_count() != 0);
        let mut snapshot = ExchangeFlowSnapshot {
            window_bytes_per_receiver: core.limits.receive_window_bytes() as u64,
            replayed_items: core.replayed_items.load(Ordering::Relaxed),
            floor_grants: core.floor_grants.load(Ordering::Relaxed),
            reserved_heads: core.reserved_heads.load(Ordering::Relaxed),
            data_calls: core.data_calls.load(Ordering::Relaxed),
            data_units: core.data_units.load(Ordering::Relaxed),
            data_wire_bytes: core.data_wire_bytes.load(Ordering::Relaxed),
            credit_publications: core.credit_publications.load(Ordering::Relaxed),
            ..Default::default()
        };
        for endpoint in endpoints.values().filter_map(Weak::upgrade) {
            endpoint.try_add_flow(&mut snapshot)?;
        }
        Some(snapshot)
    }
}
