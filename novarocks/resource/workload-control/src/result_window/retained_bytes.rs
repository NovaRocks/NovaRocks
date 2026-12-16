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

//! Observe retained data independently of admission and task lifetime.
use super::{AliasBacking, ResultCapacitySnapshot, ResultWindowAlias};
use crate::{WorkError, WorkId, scope::State};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

#[derive(Debug, Default)]
pub(crate) struct Usage {
    total: Counter,
    categories: [Counter; 5],
}

#[derive(Clone, Copy)]
enum DataKind {
    Buffer,
    Snapshot,
    Internal,
    Page,
    Response,
}

#[derive(Debug, Default)]
struct Counter {
    held: AtomicU64,
    peak: AtomicU64,
}

impl Counter {
    fn add(&self, bytes: u64) -> Result<(), WorkError> {
        let previous = self
            .held
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                n.checked_add(bytes)
            })
            .map_err(|_| WorkError::ArithmeticOverflow)?;
        self.peak.fetch_max(previous + bytes, Ordering::Relaxed);
        Ok(())
    }
    fn release(&self, bytes: u64) {
        let previous = self.held.fetch_sub(bytes, Ordering::Relaxed);
        assert!(previous >= bytes, "retained result bytes underflow");
    }
}
impl Usage {
    pub(crate) fn snapshot(&self, mut holders: ResultCapacitySnapshot) -> ResultCapacitySnapshot {
        for (i, category) in self.categories.iter().enumerate() {
            holders.current_bytes[i] = category.held.load(Ordering::Relaxed);
            holders.peak_bytes[i] = category
                .peak
                .load(Ordering::Relaxed)
                .max(holders.current_bytes[i]);
        }
        holders.retained_bytes = self.total.held.load(Ordering::Relaxed);
        holders.peak_retained_bytes = self
            .total
            .peak
            .load(Ordering::Relaxed)
            .max(holders.retained_bytes);
        holders
    }
}

pub(crate) struct RetainedBytes {
    held: AtomicU64,
    statement: Arc<Usage>,
    process: Arc<Usage>,
}
impl RetainedBytes {
    pub(crate) fn new(scope: WorkId, state: &State) -> Self {
        let root = state.nodes[&scope].root;
        Self {
            held: AtomicU64::new(0),
            statement: state.nodes[&root].result_usage.clone(),
            process: state.result_usage.clone(),
        }
    }
    fn record(&self, bytes: u64, kind: DataKind) -> Result<(), WorkError> {
        self.record_backing(bytes)?;
        self.observe(kind, bytes);
        Ok(())
    }
    fn record_backing(&self, bytes: u64) -> Result<(), WorkError> {
        self.process.total.add(bytes)?;
        if let Err(error) = self.statement.total.add(bytes) {
            self.process.total.release(bytes);
            return Err(error);
        }
        self.held.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }
    fn observe(&self, kind: DataKind, bytes: u64) {
        for usage in [&self.process, &self.statement] {
            let counter = &usage.categories[kind as usize];
            let before = counter.held.fetch_add(bytes, Ordering::Relaxed);
            counter.peak.fetch_max(before + bytes, Ordering::Relaxed);
        }
    }
    fn forget(&self, kind: DataKind, bytes: u64) {
        for usage in [&self.statement, &self.process] {
            usage.categories[kind as usize].release(bytes);
        }
    }
    fn release(&self, bytes: u64, kind: DataKind) {
        self.forget(kind, bytes);
        self.release_backing(bytes);
    }
    fn release_backing(&self, bytes: u64) {
        let old = self.held.fetch_sub(bytes, Ordering::Relaxed);
        assert!(old >= bytes, "retained result bytes underflow");
        self.statement.total.release(bytes);
        self.process.total.release(bytes);
    }
}

/// The encoded page and each response may share storage. Track their wire
/// lengths separately, without adding aliases to physical retained bytes.
pub struct ResponseBytes {
    usage: Arc<RetainedBytes>,
    kind: DataKind,
    bytes: u64,
}
impl ResponseBytes {
    fn new(usage: &Arc<RetainedBytes>, kind: DataKind, bytes: u64) -> Self {
        usage.observe(kind, bytes);
        Self {
            usage: usage.clone(),
            kind,
            bytes,
        }
    }
    pub fn response(&self) -> Self {
        Self::new(&self.usage, DataKind::Response, self.bytes)
    }
}
impl Drop for ResponseBytes {
    fn drop(&mut self) {
        self.usage.forget(self.kind, self.bytes);
    }
}

/// A receipt for actual buffer backing, retained by its original data owner.
/// Move it on handoff; keep it until the data and its aliases actually exit.
#[must_use = "the actual result backing must retain its byte receipt"]
pub struct ResultPayloadBytes {
    kind: DataKind,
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
        self.original
            .retained_bytes()
            .record(additional, self.kind)?;
        self.bytes = next;
        Ok(())
    }

    /// Call only after the original owner has destroyed the released backing.
    pub fn release_destroyed(&mut self, bytes: u64) -> Result<(), WorkError> {
        let next = self.bytes.checked_sub(bytes).ok_or(WorkError::Conflict)?;
        self.original.retained_bytes().release(bytes, self.kind);
        self.bytes = next;
        Ok(())
    }
}
impl Drop for ResultPayloadBytes {
    fn drop(&mut self) {
        self.original
            .retained_bytes()
            .release(self.bytes, self.kind);
    }
}
impl std::fmt::Debug for ResultPayloadBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResultPayloadBytes")
            .field("bytes", &self.bytes)
            .finish_non_exhaustive()
    }
}

/// Detached replay retains data observations only. It cannot start work.
pub struct ResultReplayUsage(Arc<RetainedBytes>);
impl ResultReplayUsage {
    pub fn page(&self, bytes: u64) -> ResponseBytes {
        ResponseBytes::new(&self.0, DataKind::Page, bytes)
    }
    pub fn track(&self, bytes: u64) -> Result<ResultReplayBytes, WorkError> {
        self.0.record(bytes, DataKind::Buffer)?;
        Ok(ResultReplayBytes {
            budget: Arc::clone(&self.0),
            bytes,
            category: Some(DataKind::Buffer),
        })
    }

    /// Immutable stage metadata has physical backing, but no rows awaiting
    /// production. Its encoded length is included in the replay page.
    pub fn track_stage_tree(&self, bytes: u64) -> Result<ResultReplayBytes, WorkError> {
        self.0.record_backing(bytes)?;
        Ok(ResultReplayBytes {
            budget: Arc::clone(&self.0),
            bytes,
            category: None,
        })
    }
}

/// Follow immutable data until its last actual alias exits.
#[must_use = "the actual replay backing must retain its byte receipt"]
pub struct ResultReplayBytes {
    category: Option<DataKind>,
    budget: Arc<RetainedBytes>,
    bytes: u64,
}

impl Drop for ResultReplayBytes {
    fn drop(&mut self) {
        if let Some(category) = self.category {
            self.budget.forget(category, self.bytes);
        }
        self.budget.release_backing(self.bytes);
    }
}

impl ResultWindowAlias {
    fn retained_bytes(&self) -> &Arc<RetainedBytes> {
        match &self.backing {
            AliasBacking::Window { holder, .. } => &holder.retained_bytes,
            AliasBacking::RootRetention { budget, .. } => budget,
        }
    }

    pub fn replay_usage(&self) -> ResultReplayUsage {
        ResultReplayUsage(self.retained_bytes().clone())
    }

    /// Keep the original alias and account for the data through its actual exit.
    pub fn track_payload_bytes(&self, bytes: u64) -> Result<ResultPayloadBytes, WorkError> {
        let kind = if self.class() == super::ResultWindowClass::Internal {
            DataKind::Internal
        } else {
            DataKind::Buffer
        };
        self.track(bytes, kind)
    }
    pub fn track_snapshot_bytes(&self, bytes: u64) -> Result<ResultPayloadBytes, WorkError> {
        self.track(bytes, DataKind::Snapshot)
    }
    fn track(&self, bytes: u64, kind: DataKind) -> Result<ResultPayloadBytes, WorkError> {
        let original = self.try_clone()?;
        original.retained_bytes().record(bytes, kind)?;
        Ok(ResultPayloadBytes {
            original,
            bytes,
            kind,
        })
    }
    pub fn retained_payload_bytes(&self) -> u64 {
        self.retained_bytes().held.load(Ordering::Acquire)
    }
}
