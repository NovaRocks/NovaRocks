// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information regarding
// copyright ownership. The ASF licenses this file to you under the
// Apache License, Version 2.0 (the "License"); you may not use this
// file except in compliance with the License. You may obtain a copy at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Authenticated incoming connections backed by actual listener positions.
//! A signed process and manifest lane identify a key; source ports, subjects,
//! request bodies and topology lookups are not identity authorities. Unsealed
//! connections remain under the separate original physical/acquisition gates.

use std::io;
use std::sync::{Mutex, MutexGuard};

use novarocks_execution_types::result_support::ResultSupportGeometry;
use novarocks_rpc_codec::rpc::{RPC_METHODS, RpcDirection, RpcEndpointDomain, RpcTrafficClass};
use novarocks_rpc_trust::RpcProcessIdentity;

const GEOMETRY: ResultSupportGeometry = ResultSupportGeometry::V1;
const BACKENDS: usize = GEOMETRY.transport_maximum_live_workers as usize;
const COORDINATORS: usize = GEOMETRY.transport_authenticated_live_coordinators_per_worker as usize;
/// A validated signed peer and one incoming manifest lane, shared by all of
/// that lane's methods. The endpoint domain is part of exact identity.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RpcIncomingKey {
    peer: RpcProcessIdentity,
    endpoint: RpcEndpointDomain,
    traffic: RpcTrafficClass,
}

impl RpcIncomingKey {
    pub(crate) fn new(
        peer: RpcProcessIdentity,
        endpoint: RpcEndpointDomain,
        traffic: RpcTrafficClass,
    ) -> io::Result<Self> {
        let allowed = traffic != RpcTrafficClass::Retired
            && RPC_METHODS.iter().any(|contract| {
                contract.endpoint == endpoint
                    && contract.traffic == traffic
                    && matches!(
                        (peer, contract.direction),
                        (
                            RpcProcessIdentity::Coordinator(_),
                            RpcDirection::CoordinatorToWorker
                        ) | (RpcProcessIdentity::Worker(_), RpcDirection::WorkerToWorker)
                    )
            });
        if !allowed {
            return Err(invalid());
        }
        Ok(Self {
            peer,
            endpoint,
            traffic,
        })
    }

    pub(crate) const fn peer(self) -> RpcProcessIdentity {
        self.peer
    }
    #[cfg(test)]
    pub(crate) const fn endpoint(self) -> RpcEndpointDomain {
        self.endpoint
    }
    pub(crate) const fn traffic(self) -> RpcTrafficClass {
        self.traffic
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Phase {
    Vacant,
    Live,
    Closing,
    RetiringLive,
}

#[derive(Clone, Copy)]
struct Row {
    key: Option<RpcIncomingKey>,
    generation: u64,
    phase: Phase,
}

impl Row {
    const VACANT: Self = Self {
        key: None,
        generation: 0,
        phase: Phase::Vacant,
    };
}
struct State {
    rows: Vec<Row>,
}

/// Tokens refer to their exact issuing StockCore, retained by the caller.
/// They neither own a position nor prove that its physical aliases have exited.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RpcIncomingKeySlot {
    index: usize,
    generation: u64,
}

pub(crate) struct RpcIncomingKeyCapacity {
    state: Mutex<State>,
}

fn invalid() -> io::Error {
    io::ErrorKind::InvalidInput.into()
}
fn full() -> io::Error {
    io::ErrorKind::WouldBlock.into()
}

// A Coordinator may reconnect before its old generation has begun
// closing. The steady pool size is not an authenticated socket limit.
// Exchange and RuntimeFilter retain their independent peer contracts.
fn live_limit(key: RpcIncomingKey) -> Option<usize> {
    match key.traffic() {
        RpcTrafficClass::Coordinator(_) => None,
        RpcTrafficClass::Exchange => {
            Some(GEOMETRY.transport_exchange_connections_per_peer as usize)
        }
        RpcTrafficClass::RuntimeFilter => {
            Some(GEOMETRY.transport_runtime_filter_connections_per_peer as usize)
        }
        RpcTrafficClass::Retired => unreachable!("retired key"),
    }
}

fn closing_positions(key: RpcIncomingKey) -> usize {
    (match key.traffic() {
        RpcTrafficClass::Coordinator(_) => GEOMETRY.transport_closing_positions_per_lane,
        RpcTrafficClass::Exchange => GEOMETRY.transport_exchange_closing_positions_per_peer,
        RpcTrafficClass::RuntimeFilter => {
            GEOMETRY.transport_runtime_filter_closing_positions_per_peer
        }
        RpcTrafficClass::Retired => unreachable!("retired key"),
    }) as usize
}

impl State {
    fn row(&self, token: RpcIncomingKeySlot) -> io::Result<Row> {
        self.rows
            .get(token.index)
            .copied()
            .filter(|row| row.phase != Phase::Vacant && row.generation == token.generation)
            .ok_or_else(invalid)
    }
    fn count(&self, key: RpcIncomingKey, phases: &[Phase]) -> usize {
        self.rows
            .iter()
            .filter(|row| row.key == Some(key) && phases.contains(&row.phase))
            .count()
    }
    fn admits_peer(&self, key: RpcIncomingKey) -> bool {
        if self
            .rows
            .iter()
            .any(|row| row.key.is_some_and(|stored| stored.peer == key.peer))
        {
            return true;
        }
        let is_coordinator = |peer| matches!(peer, RpcProcessIdentity::Coordinator(_));
        let mut count = 0;
        for (index, row) in self.rows.iter().enumerate() {
            let Some(stored) = row.key else {
                continue;
            };
            if is_coordinator(stored.peer) != is_coordinator(key.peer()) {
                continue;
            }
            if !self.rows[..index]
                .iter()
                .any(|previous| previous.key.is_some_and(|other| other.peer == stored.peer))
            {
                count += 1;
            }
        }
        count
            < if is_coordinator(key.peer()) {
                COORDINATORS
            } else {
                BACKENDS
            }
    }
}

impl RpcIncomingKeyCapacity {
    /// Each row represents an already admitted physical connection. Allocate
    /// on demand and reuse slots only after the last socket alias exits.
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(State { rows: Vec::new() }),
        }
    }
    fn lock(&self) -> io::Result<MutexGuard<'_, State>> {
        self.state
            .lock()
            .map_err(|_| io::ErrorKind::InvalidData.into())
    }
    /// Seal one authenticated physical connection as Live. No Connecting row
    /// is created here, and Closing/Retiring rows still retain peer identity.
    pub(crate) fn claim(&self, key: RpcIncomingKey) -> io::Result<RpcIncomingKeySlot> {
        let mut state = self.lock()?;
        if !state.admits_peer(key)
            || live_limit(key)
                .is_some_and(|limit| state.count(key, &[Phase::Live, Phase::RetiringLive]) >= limit)
        {
            return Err(full());
        }
        let index = match state
            .rows
            .iter()
            .position(|row| row.phase == Phase::Vacant && row.generation != u64::MAX)
        {
            Some(index) => index,
            None => {
                state.rows.try_reserve(1).map_err(io::Error::other)?;
                state.rows.push(Row::VACANT);
                state.rows.len() - 1
            }
        };
        let generation = state.rows[index]
            .generation
            .checked_add(1)
            .ok_or_else(full)?;
        state.rows[index] = Row {
            key: Some(key),
            generation,
            phase: Phase::Live,
        };
        Ok(RpcIncomingKeySlot { index, generation })
    }
    /// Closing may free a live charge, but never the physical position. If its
    /// single Closing row is occupied, keep the retiring live charge instead.
    pub(crate) fn retire(&self, token: RpcIncomingKeySlot) -> io::Result<()> {
        let mut state = self.lock()?;
        let row = state.row(token)?;
        match row.phase {
            Phase::Closing | Phase::RetiringLive => return Ok(()),
            Phase::Live => {}
            Phase::Vacant => return Err(invalid()),
        }
        let key = row.key.ok_or_else(invalid)?;
        state.rows[token.index].phase =
            if state.count(key, &[Phase::Closing]) < closing_positions(key) {
                Phase::Closing
            } else {
                Phase::RetiringLive
            };
        Ok(())
    }
    /// Call only after the exact physical generation's last original alias
    /// exits. A stale or already-exited token cannot alter a replacement row.
    pub(crate) fn exit(&self, token: RpcIncomingKeySlot) -> io::Result<()> {
        let mut state = self.lock()?;
        state.row(token)?;
        state.rows[token.index].key = None;
        state.rows[token.index].phase = Phase::Vacant;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
