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

//! Actual retained result buffers share the original result owner's budget.
//! Responsibility quantities and SDK layout estimates never reserve bytes.

use super::{AliasBacking, ResultWindowAlias};
use crate::{WorkError, scope::State};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};

pub(crate) struct RetainedBytes {
    limit: u64,
    held: AtomicU64,
    replay: Arc<ProcessReplayBytes>,
}
impl RetainedBytes {
    pub(crate) fn new(limit: u64, state: &State) -> Self {
        let replay = state
            .result_replay_bytes
            .as_ref()
            .expect("the original result profile configured replay bytes");
        Self {
            limit,
            held: AtomicU64::new(0),
            replay: Arc::clone(replay),
        }
    }
    fn reserve(&self, bytes: u64, headroom: u64) -> Result<(), WorkError> {
        let mut held = self.held.load(Ordering::Acquire);
        loop {
            let next = held
                .checked_add(bytes)
                .ok_or(WorkError::ArithmeticOverflow)?;
            if next
                .checked_add(headroom)
                .ok_or(WorkError::ArithmeticOverflow)?
                > self.limit
            {
                // This is the same Root's retained data. Waiting for itself
                // cannot make this append or old+new replacement fit.
                return Err(WorkError::Capacity("retained result bytes"));
            }
            match self
                .held
                .compare_exchange_weak(held, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return Ok(()),
                Err(current) => held = current,
            }
        }
    }
    fn release(&self, bytes: u64) {
        let old = self.held.fetch_sub(bytes, Ordering::AcqRel);
        assert!(old >= bytes, "retained result byte receipt underflow");
    }
    pub(crate) fn limit(&self) -> u64 {
        self.limit
    }
}

/// Role-local accounting for paid immutable replay. The configured complete
/// window geometry supplies its ceiling, while live positions remain a
/// separate admission resource.
pub(crate) struct ProcessReplayBytes {
    limit: u128,
    held: Mutex<u128>,
}

impl ProcessReplayBytes {
    pub(crate) fn new(limit: u128) -> Self {
        Self {
            limit,
            held: Mutex::new(0),
        }
    }
}

/// A receipt for actual buffer backing, retained by its original data owner.
/// Move it on handoff; keep it until the data and its aliases actually exit.
#[must_use = "the actual result backing must retain its byte receipt"]
pub struct ResultPayloadBytes {
    original: ResultWindowAlias,
    bytes: u64,
}
impl ResultPayloadBytes {
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    pub fn belongs_to(&self, window: &ResultWindowAlias) -> bool {
        self.original.shares_capacity_with(window)
    }

    /// Reserve before constructing additional backing. A refused append does
    /// not change this receipt or the original owner's retained byte count.
    pub fn try_grow(&mut self, additional: u64) -> Result<(), WorkError> {
        let next = self
            .bytes
            .checked_add(additional)
            .ok_or(WorkError::ArithmeticOverflow)?;
        self.original.retained_bytes().reserve(additional, 0)?;
        self.bytes = next;
        Ok(())
    }

    /// Call only after the original owner has destroyed the released backing.
    pub fn release_destroyed(&mut self, bytes: u64) -> Result<(), WorkError> {
        let next = self.bytes.checked_sub(bytes).ok_or(WorkError::Conflict)?;
        self.original.retained_bytes().release(bytes);
        self.bytes = next;
        Ok(())
    }
}
impl Drop for ResultPayloadBytes {
    fn drop(&mut self) {
        self.original.retained_bytes().release(self.bytes);
    }
}
impl std::fmt::Debug for ResultPayloadBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResultPayloadBytes")
            .field("bytes", &self.bytes)
            .finish_non_exhaustive()
    }
}

/// The original byte ledger for immutable protocol replay. This capability
/// carries no Work responsibility, result position, or execution rights.
pub struct ResultReplayBudget(Arc<RetainedBytes>);

impl ResultReplayBudget {
    /// Authorize a whole immutable backing before encoding. The same original
    /// bytes ledger consults live source, row, envelope and replay receipts.
    pub fn try_reserve(&self, bytes: u64, headroom: u64) -> Result<ResultReplayBytes, WorkError> {
        // The role lock protects the aggregate check through publication of
        // both charges. A refusal leaves both ledgers unchanged.
        let mut held = self.0.replay.held.lock().unwrap();
        let next = held
            .checked_add(u128::from(bytes))
            .ok_or(WorkError::ArithmeticOverflow)?;
        if next > self.0.replay.limit {
            return Err(WorkError::Capacity("process result replay bytes"));
        }
        self.0.reserve(bytes, headroom)?;
        *held = next;
        Ok(ResultReplayBytes {
            budget: Arc::clone(&self.0),
            bytes,
        })
    }
}

/// Paid replay backing survives original execution retirement. Its bytes
/// remain charged until the actual last alias of this immutable backing exits.
#[must_use = "the actual replay backing must retain its byte receipt"]
pub struct ResultReplayBytes {
    budget: Arc<RetainedBytes>,
    bytes: u64,
}

impl Drop for ResultReplayBytes {
    fn drop(&mut self) {
        let mut held = self.budget.replay.held.lock().unwrap();
        self.budget.release(self.bytes);
        *held -= u128::from(self.bytes);
    }
}

impl ResultWindowAlias {
    fn retained_bytes(&self) -> &Arc<RetainedBytes> {
        match &self.backing {
            AliasBacking::Window { holder, .. } => &holder.retained_bytes,
            AliasBacking::InternalRoot { budget, .. }
            | AliasBacking::RootRetention { budget, .. } => budget,
        }
    }

    /// Carry the same byte accounting into bounded immutable replay, without
    /// keeping a physical result position or Root responsibility alive.
    pub fn replay_budget(&self) -> ResultReplayBudget {
        ResultReplayBudget(Arc::clone(self.retained_bytes()))
    }

    /// Reserve actual backing against this original result owner's budget.
    /// Cloning retention or a manifest binding does not itself reserve bytes.
    pub fn reserve_payload_bytes(&self, bytes: u64) -> Result<ResultPayloadBytes, WorkError> {
        self.reserve_payload_bytes_with_headroom(bytes, 0)
    }

    /// Reserve its full backing in a single ledger update, preserving space
    /// already set aside by the owner for mandatory backing. The headroom is
    /// checked in the same operation and does not add to this receipt.
    pub fn reserve_payload_bytes_with_headroom(
        &self,
        bytes: u64,
        headroom: u64,
    ) -> Result<ResultPayloadBytes, WorkError> {
        let original = self.try_clone()?;
        original.retained_bytes().reserve(bytes, headroom)?;
        Ok(ResultPayloadBytes { original, bytes })
    }

    /// Observe the original configured data budget. This neither reserves
    /// backing nor grants a computation, Source, manifest, or dispatch right.
    pub fn payload_capacity_bytes(&self) -> u64 {
        self.retained_bytes().limit()
    }

    pub fn retained_payload_bytes(&self) -> u64 {
        self.retained_bytes().held.load(Ordering::Acquire)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_prepays_the_original_and_role_ledgers_or_neither() {
        let replay = Arc::new(ProcessReplayBytes::new(100));
        let state = State {
            result_replay_bytes: Some(Arc::clone(&replay)),
            ..State::default()
        };
        let first = ResultReplayBudget(Arc::new(RetainedBytes::new(80, &state)));
        let second = ResultReplayBudget(Arc::new(RetainedBytes::new(80, &state)));
        let paid = first.try_reserve(60, 20).unwrap();
        assert_eq!(*replay.held.lock().unwrap(), 60);

        assert!(matches!(
            second.try_reserve(41, 0),
            Err(WorkError::Capacity("process result replay bytes"))
        ));
        assert_eq!(second.0.held.load(Ordering::Acquire), 0);
        assert_eq!(*replay.held.lock().unwrap(), 60);

        assert!(matches!(
            first.try_reserve(21, 0),
            Err(WorkError::Capacity("retained result bytes"))
        ));
        assert_eq!(first.0.held.load(Ordering::Acquire), 60);
        let other = second.try_reserve(40, 40).unwrap();
        assert_eq!(*replay.held.lock().unwrap(), 100);
        drop((first, paid));
        assert_eq!(*replay.held.lock().unwrap(), 40);
        let reused = second.try_reserve(40, 0).unwrap();
        assert_eq!(second.0.held.load(Ordering::Acquire), 80);
        drop((other, reused));
        assert_eq!(second.0.held.load(Ordering::Acquire), 0);
        assert_eq!(*replay.held.lock().unwrap(), 0);
    }
}
