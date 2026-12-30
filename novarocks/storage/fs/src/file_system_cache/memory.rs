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

//! Complete immutable files shared by readers of one role.
//! Authorization and source I/O belong to the caller, never to the index.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use bytes::Bytes;
use hashlink::LinkedHashMap;

use super::MetadataKey;

pub struct MemoryStore {
    capacity: u64,
    max_content_length: u64,
    ttl: Duration,
    now: Box<dyn Fn() -> Instant + Send + Sync>,
    state: Mutex<Index>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MemoryCatalogStats {
    pub hits: u64,
    pub misses: u64,
    pub bypasses: u64,
    pub failures: u64,
    pub fills: u64,
    pub filled_bytes: u64,
    pub bytes_read_from_cache: u64,
    pub bytes_read_externally: u64,
    pub failed_read_bytes: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MemorySnapshot {
    pub capacity_bytes: u64,
    pub retained_bytes: u64,
    pub expanding_bytes: u64,
    pub evictions: u64,
    pub catalogs: BTreeMap<String, MemoryCatalogStats>,
}

#[derive(Default)]
struct Index {
    entries: LinkedHashMap<MetadataKey, Entry>,
    oldest_write: Option<Instant>,
    stats: MemorySnapshot,
}

struct Entry {
    bytes: Bytes,
    weight: u64,
    written: Instant,
}

impl Index {
    fn catalog(&mut self, catalog: &str) -> &mut MemoryCatalogStats {
        if !self.stats.catalogs.contains_key(catalog) {
            self.stats
                .catalogs
                .insert(catalog.to_owned(), MemoryCatalogStats::default());
        }
        self.stats
            .catalogs
            .get_mut(catalog)
            .expect("registered catalog")
    }

    fn available(&self) -> u64 {
        self.stats.capacity_bytes - self.stats.expanding_bytes - self.stats.retained_bytes
    }

    fn expire_key(&mut self, key: &MetadataKey, now: Instant, ttl: Duration) {
        if self
            .entries
            .get(key)
            .is_some_and(|entry| now.duration_since(entry.written) >= ttl)
        {
            let entry = self.entries.remove(key).expect("expired entry");
            self.stats.retained_bytes -= entry.weight;
            self.stats.evictions = self.stats.evictions.saturating_add(1);
        }
    }

    // A hit moves an entry in the LRU without changing its write time. Only
    // scan for expired entries under pressure, before displacing live files.
    fn reclaim_expired(&mut self, now: Instant, ttl: Duration) {
        if self
            .oldest_write
            .is_none_or(|first| now.duration_since(first) < ttl)
        {
            return;
        }
        let mut oldest = None;
        self.entries.retain_with_order(|_, entry| {
            if now.duration_since(entry.written) >= ttl {
                self.stats.retained_bytes -= entry.weight;
                self.stats.evictions = self.stats.evictions.saturating_add(1);
                false
            } else {
                oldest = Some(entry.written.min(oldest.unwrap_or(entry.written)));
                true
            }
        });
        self.oldest_write = oldest;
    }

    fn invalidate(&mut self, matches: impl Fn(&str) -> bool) {
        self.entries.retain_with_order(|key, entry| {
            if matches(key.location()) {
                self.stats.retained_bytes -= entry.weight;
                false
            } else {
                true
            }
        });
    }
}

impl MemoryStore {
    pub fn new(capacity: u64, max_content_length: u64, ttl: Duration) -> Self {
        Self::with_clock(capacity, max_content_length, ttl, Instant::now)
    }

    /// Use the owning role's monotonic clock for all lookups and writes.
    pub fn with_clock(
        capacity: u64,
        max_content_length: u64,
        ttl: Duration,
        now: impl Fn() -> Instant + Send + Sync + 'static,
    ) -> Self {
        Self {
            capacity,
            max_content_length,
            ttl,
            now: Box::new(now),
            state: Mutex::new(Index {
                stats: MemorySnapshot {
                    capacity_bytes: capacity,
                    ..MemorySnapshot::default()
                },
                ..Index::default()
            }),
        }
    }

    fn index(&self) -> MutexGuard<'_, Index> {
        self.state.lock().expect("metadata cache index")
    }

    pub fn accepts(&self, length: u64) -> bool {
        !self.ttl.is_zero()
            && self.capacity != 0
            && length <= self.max_content_length
            && length <= self.capacity
    }

    /// The returned alias remains readable after invalidation or eviction.
    pub fn lookup(&self, key: &MetadataKey) -> Option<Bytes> {
        if !self.accepts(0) {
            return None;
        }
        let mut index = self.index();
        index.expire_key(key, (self.now)(), self.ttl);
        let bytes = index.entries.to_back(key).map(|entry| entry.bytes.clone());
        let stats = index.catalog(key.catalog());
        if bytes.is_some() {
            stats.hits = stats.hits.saturating_add(1);
        } else {
            stats.misses = stats.misses.saturating_add(1);
        }
        bytes
    }

    /// A failed optional copy cannot affect delivery of the original bytes.
    /// Concurrent readers can each finish a load. Only the first live copy
    /// is retained, with its original expiration time.
    pub fn publish(&self, key: MetadataKey, bytes: Bytes) -> bool {
        let length = bytes.len() as u64;
        if !self.accepts(length) || key.weight() > self.capacity - length {
            return false;
        }

        // Bytes may be a slice of a much larger source allocation. Compact
        // it outside the index lock and charge the actual retained capacity.
        let mut copy = Vec::new();
        if copy.try_reserve_exact(bytes.len()).is_err() {
            return false;
        }
        copy.extend_from_slice(&bytes);
        let Some(weight) = key.weight().checked_add(copy.capacity() as u64) else {
            return false;
        };
        let bytes = Bytes::from(copy);
        let mut discarded = Vec::new();
        let mut index = self.index();
        let now = (self.now)();
        index.expire_key(&key, now, self.ttl);
        if index.entries.contains_key(&key)
            || weight > self.capacity - index.stats.expanding_bytes
            || index.entries.try_reserve(1).is_err()
        {
            return false;
        }
        if weight > index.available() {
            index.reclaim_expired(now, self.ttl);
        }
        while weight > index.available() {
            let oldest = index.entries.pop_front().expect("positive retained weight");
            index.stats.retained_bytes -= oldest.1.weight;
            index.stats.evictions = index.stats.evictions.saturating_add(1);
            discarded.push(oldest);
        }
        let written = (self.now)();
        if index.entries.is_empty() {
            index.oldest_write = Some(written);
        }
        index.stats.retained_bytes += weight;
        let catalog = index.catalog(key.catalog());
        catalog.fills = catalog.fills.saturating_add(1);
        catalog.filled_bytes = catalog.filled_bytes.saturating_add(length);
        index.entries.insert(
            key,
            Entry {
                bytes,
                weight,
                written,
            },
        );
        true
    }

    /// Reserve optional whole-file read space without waiting for other
    /// readers or displacing live entries. Release before publication.
    pub fn try_expand(&self, length: u64) -> Option<ExpansionPermit<'_>> {
        if !self.accepts(length) {
            return None;
        }
        let mut index = self.index();
        if length > index.available() {
            index.reclaim_expired((self.now)(), self.ttl);
            if length > index.available() {
                return None;
            }
        }
        index.stats.expanding_bytes += length;
        Some(ExpansionPermit {
            store: self,
            length,
        })
    }

    pub fn invalidate(&self, location: &str) {
        self.index().invalidate(|path| path == location);
    }

    pub fn invalidate_prefix(&self, prefix: &str) {
        self.index().invalidate(|path| path.starts_with(prefix));
    }

    /// Count successful source reads and cache delivery independently.
    /// A cold range may deliver only a small slice of a complete load.
    pub fn record_read(&self, catalog: &str, cached: u64, external: u64) {
        let mut index = self.index();
        let stats = index.catalog(catalog);
        stats.bytes_read_from_cache = stats.bytes_read_from_cache.saturating_add(cached);
        stats.bytes_read_externally = stats.bytes_read_externally.saturating_add(external);
    }

    pub fn record_bypass(&self, catalog: &str) {
        let mut index = self.index();
        let stats = index.catalog(catalog);
        stats.bypasses = stats.bypasses.saturating_add(1);
    }

    pub fn record_failure(&self, catalog: &str) {
        let mut index = self.index();
        let stats = index.catalog(catalog);
        stats.failures = stats.failures.saturating_add(1);
    }

    pub fn record_failed_bytes(&self, catalog: &str, bytes: u64) {
        let mut index = self.index();
        let stats = index.catalog(catalog);
        stats.failed_read_bytes = stats.failed_read_bytes.saturating_add(bytes);
    }

    pub fn snapshot(&self) -> MemorySnapshot {
        self.index().stats.clone()
    }
}

#[must_use]
pub struct ExpansionPermit<'a> {
    store: &'a MemoryStore,
    length: u64,
}

impl Drop for ExpansionPermit<'_> {
    fn drop(&mut self) {
        self.store.index().stats.expanding_bytes -= self.length;
    }
}
