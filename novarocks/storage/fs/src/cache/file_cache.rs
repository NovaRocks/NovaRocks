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

//! One worker's exact-range cache. The role supplies allocation attribution;
//! readers retain their original storage, cancellation and delivery policy.

use std::borrow::{Borrow, Cow};
use std::collections::HashSet;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use hashlink::LinkedHashMap;
use novarocks_connector_types::StorageAccessDomainId;

use crate::{BoundFile, FileCancellation, FileGeneration, FileResult};

/// Execute the supplied step synchronously, exactly once, with the worker's
/// cache service as allocation owner instead of the calling Task.
pub trait FileCacheScope: Send + Sync {
    fn run(&self, step: &mut dyn FnMut());
}

pub struct FileCache {
    capacity: NonZeroU64,
    index: Mutex<Index>,
    indexed_bytes: AtomicU64,
    scope: Arc<dyn FileCacheScope>,
}

#[derive(Default)]
struct Index {
    entries: LinkedHashMap<StoredKey, Entry>,
    filling: HashSet<StoredKey>,
}

struct Entry {
    bytes: Bytes,
    weight: u64,
}

#[derive(Eq, Hash, PartialEq)]
struct Key<'a> {
    domain: StorageAccessDomainId,
    path: Cow<'a, str>,
    generation: Cow<'a, FileGeneration>,
    file_size: u64,
    modification_time: Option<i64>,
    offset: u64,
    length: usize,
}

// The owned and borrowed keys use the same field comparison and hash. The
// registration moves into the LRU on publication, including its one path.
#[derive(Eq, Hash, PartialEq)]
struct StoredKey {
    key: Key<'static>,
}

impl<'a> Borrow<Key<'a>> for StoredKey {
    fn borrow(&self) -> &Key<'a> {
        &self.key
    }
}

impl Key<'_> {
    fn store(&self) -> Option<StoredKey> {
        let mut path = String::new();
        path.try_reserve_exact(self.path.len()).ok()?;
        path.push_str(&self.path);
        Some(StoredKey {
            key: Key {
                path: Cow::Owned(path),
                generation: Cow::Owned(self.generation.as_ref().clone()),
                domain: self.domain,
                file_size: self.file_size,
                modification_time: self.modification_time,
                offset: self.offset,
                length: self.length,
            },
        })
    }

    fn weight(&self, payload_capacity: usize) -> Option<u64> {
        let path_capacity = match &self.path {
            Cow::Borrowed(path) => path.len(),
            Cow::Owned(path) => path.capacity(),
        };
        let bytes = size_of::<StoredKey>()
            .checked_add(path_capacity)?
            .checked_add(self.generation.heap_bytes())?
            .checked_add(payload_capacity)?;
        u64::try_from(bytes).ok()
    }
}

impl FileCache {
    pub fn new(capacity: NonZeroU64, scope: Arc<dyn FileCacheScope>) -> Arc<Self> {
        let mut cache = None;
        scope.run(&mut || {
            cache = Some(Arc::new(Self {
                capacity,
                index: Mutex::default(),
                indexed_bytes: AtomicU64::new(0),
                scope: Arc::clone(&scope),
            }));
        });
        cache.expect("file cache scope must run the construction step")
    }

    /// A committed weight, independent of live aliases and in-flight fills.
    pub fn indexed_bytes(&self) -> u64 {
        self.indexed_bytes.load(Ordering::Relaxed)
    }

    fn key<'a>(&self, file: &'a BoundFile, offset: u64, length: usize) -> Option<Key<'a>> {
        let identity = file.identity();
        if !std::ptr::eq(self, file.file_cache()?.as_ref())
            || length == 0
            || offset.checked_add(u64::try_from(length).ok()?)? > identity.file_size()
        {
            return None;
        }
        Some(Key {
            domain: file.access_domain(),
            path: Cow::Borrowed(file.location().original()),
            generation: Cow::Borrowed(identity.generation()?),
            file_size: identity.file_size(),
            modification_time: identity.modification_time(),
            offset,
            length,
        })
    }

    pub fn lookup(&self, file: &BoundFile, offset: u64, length: usize) -> Option<Bytes> {
        let key = self.key(file, offset, length)?;
        self.lookup_key(&key)
    }

    fn lookup_key(&self, key: &Key<'_>) -> Option<Bytes> {
        let mut bytes = None;
        self.scope.run(&mut || {
            let mut index = self.index.lock().expect("file cache index");
            bytes = index.entries.to_back(key).map(|entry| entry.bytes.clone());
        });
        bytes
    }

    /// Attempt an optional fill from a completed private read. Only the
    /// requested slice is copied. The caller delivers its original bytes.
    pub fn populate(
        &self,
        file: &BoundFile,
        offset: u64,
        bytes: &[u8],
        cancellation: &FileCancellation,
    ) -> FileResult<()> {
        cancellation.check()?;
        if let Some(key) = self.key(file, offset, bytes.len()) {
            self.scope.run(&mut || {
                self.try_fill(&key, cancellation, || {
                    let mut copy = Vec::new();
                    copy.try_reserve_exact(bytes.len()).ok()?;
                    copy.extend_from_slice(bytes);
                    Some(copy)
                });
            });
        }
        cancellation.check()
    }

    fn try_fill(
        &self,
        key: &Key<'_>,
        cancellation: &FileCancellation,
        copy: impl FnOnce() -> Option<Vec<u8>>,
    ) {
        if key
            .weight(key.length)
            .is_none_or(|weight| weight > self.capacity.get())
        {
            return;
        }
        let Some(fill) = self.begin_fill(key) else {
            return;
        };
        if !cancellation.is_cancelled()
            && let Some(copy) = copy()
        {
            fill.publish(copy, cancellation);
        }
    }

    fn begin_fill<'a>(&'a self, key: &'a Key<'a>) -> Option<Fill<'a>> {
        {
            let index = self.index.lock().expect("file cache index");
            if index.entries.contains_key(key) || index.filling.contains(key) {
                return None;
            }
        }
        // Copy even long paths outside the lock. A concurrent publisher or
        // another registration can win while the key is being prepared.
        let stored = key.store()?;
        let mut index = self.index.lock().expect("file cache index");
        if index.entries.contains_key(key) || !index.filling.insert(stored) {
            return None;
        }
        Some(Fill {
            cache: self,
            pending: Some(key),
        })
    }
}

struct Fill<'a> {
    cache: &'a FileCache,
    pending: Option<&'a Key<'a>>,
}

impl Fill<'_> {
    fn publish(mut self, copy: Vec<u8>, cancellation: &FileCancellation) {
        // Declare discarded storage before the guard so its destructor runs
        // outside the lock. The same holds for a rejected candidate.
        let mut evicted = Vec::new();
        let mut index = self.cache.index.lock().expect("file cache index");
        let key = self.pending.take().expect("unsettled file cache fill");
        let stored = index.filling.take(key).expect("registered file cache fill");
        let Some(weight) = stored.key.weight(copy.capacity()) else {
            return;
        };
        let Some(available) = self.cache.capacity.get().checked_sub(weight) else {
            return;
        };
        if cancellation.is_cancelled() || index.entries.contains_key(key) {
            return;
        }

        let mut total = self.cache.indexed_bytes();
        while total > available {
            let oldest = index
                .entries
                .pop_front()
                .expect("positive file cache weight");
            total -= oldest.1.weight;
            evicted.push(oldest);
        }
        index.entries.insert(
            stored,
            Entry {
                bytes: Bytes::from(copy),
                weight,
            },
        );
        // total <= capacity - weight, so publication cannot overflow.
        self.cache
            .indexed_bytes
            .store(total + weight, Ordering::Relaxed);
    }
}

impl Drop for Fill<'_> {
    fn drop(&mut self) {
        if let Some(key) = self.pending.take() {
            let mut index = self.cache.index.lock().expect("file cache index");
            index.filling.remove(key);
        }
    }
}

#[cfg(test)]
mod tests;
