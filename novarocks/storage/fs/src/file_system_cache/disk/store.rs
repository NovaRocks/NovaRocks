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

//! Directory-local storage. The index lock never covers filesystem I/O.
//! Recovery takes the mutation gate exclusively while it counts files. Live
//! requests only try that gate and can always continue with the source.

use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File};
use std::io;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use std::time::{Duration, SystemTime};

use hashlink::LinkedHashMap;
use tempfile::NamedTempFile;

use super::PageKey;
use super::entry::{Entry, FileId, Writing};

pub(crate) struct Directory {
    pub(super) observation:
        novarocks_connector_api::connector::read_stack::ConnectorWorkObservation,
    root: PathBuf,
    capacity: u64,
    ttl: Duration,
    now: Box<dyn Fn() -> SystemTime + Send + Sync>,
    changes: RwLock<()>,
    state: Mutex<State>,
    // Release the directory only after abandoned files are dropped.
    _exclusive: File,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DirectorySnapshot {
    pub used: u64,
    pub reserved: u64,
    pub entries: usize,
    pub index_capacity: usize,
    pub evictions: u64,
    pub fill_failures: u64,
    pub scanned: u64,
    pub ready: bool,
}

#[derive(Default)]
struct State {
    index: Index,
    stats: DirectorySnapshot,
    pending: HashSet<FileId>,
    abandoned: Vec<(FileId, NamedTempFile, u64)>,
    generation: u64,
    stopped: bool,
}

#[derive(Default)]
struct Index {
    #[cfg(test)]
    deny_next_growth: bool,
    recent: LinkedHashMap<PageKey, Entry>,
    writes: BTreeMap<(SystemTime, FileId), PageKey>,
}

impl Index {
    fn reserve_entry(&mut self) -> bool {
        #[cfg(test)]
        if std::mem::take(&mut self.deny_next_growth) {
            return false;
        }
        self.recent.try_reserve(1).is_ok()
    }

    fn insert(&mut self, key: PageKey, entry: Entry) {
        self.writes.insert((entry.written, entry.id), key);
        self.recent.insert(key, entry);
    }

    fn remove(&mut self, key: PageKey) -> Option<Entry> {
        let entry = self.recent.remove(&key)?;
        self.writes.remove(&(entry.written, entry.id));
        Some(entry)
    }

    fn victim(&mut self, now: SystemTime, ttl: Duration) -> Option<Entry> {
        let (_, oldest) = self.writes.first_key_value()?;
        let key = if self.recent[oldest].fresh(now, ttl) {
            *self.recent.front()?.0
        } else {
            *oldest
        };
        self.remove(key)
    }
}

impl Directory {
    pub(crate) fn open(root: &Path, capacity: u64, ttl: Duration) -> io::Result<Arc<Self>> {
        Self::with_clock(root, capacity, ttl, SystemTime::now)
    }

    pub(super) fn with_clock(
        root: &Path,
        capacity: u64,
        ttl: Duration,
        now: impl Fn() -> SystemTime + Send + Sync + 'static,
    ) -> io::Result<Arc<Self>> {
        let root = std::path::absolute(root)?.join(".novarocks-pages-v1");
        fs::create_dir_all(&root)?;
        if !fs::symlink_metadata(&root)?.is_dir() {
            return Err(io::Error::other("Expected a private page directory"));
        }
        let exclusive = File::open(&root)?;
        exclusive.try_lock().map_err(io::Error::from)?;
        NamedTempFile::new_in(&root)?.close()?;
        Ok(Arc::new(Self {
            root,
            observation: Default::default(),
            _exclusive: exclusive,
            capacity,
            ttl,
            now: Box::new(now),
            changes: RwLock::new(()),
            state: Mutex::default(),
        }))
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("disk cache directory")
    }

    pub(crate) fn capacity(&self) -> u64 {
        self.capacity
    }

    pub(crate) fn snapshot(&self) -> DirectorySnapshot {
        let state = self.state();
        DirectorySnapshot {
            entries: state.index.recent.len(),
            index_capacity: state.index.recent.capacity(),
            ..state.stats
        }
    }

    pub(super) fn needs_inventory(&self) -> bool {
        if self.capacity == 0 || self.ttl.is_zero() {
            return false;
        }
        let state = self.state();
        !state.stopped && !state.stats.ready
    }

    pub(crate) fn ready(&self) -> bool {
        self.state().stats.ready
    }

    pub(super) fn has_room_for(&self, len: u64) -> bool {
        let state = self.state();
        // Abandoned files are reaped by reserve itself. Counting them as
        // in-flight here would prevent the last abandoned fill being reaped.
        state.stats.ready
            && (self.capacity.saturating_sub(state.stats.reserved) >= len
                || !state.abandoned.is_empty())
    }

    #[cfg(test)]
    pub(super) fn deny_next_growth(&self) {
        self.state().index.deny_next_growth = true;
    }

    pub(crate) fn shrink(&self) {
        self.suspend(false);
    }

    pub(crate) fn stop(&self) {
        self.suspend(true);
    }

    fn suspend(&self, stop: bool) {
        let mut state = self.state();
        state.stopped |= stop;
        state.stats.ready = false;
        state.generation += 1;
        let old = std::mem::take(&mut state.index);
        drop(state);
        drop(old);
    }

    /// Caller supplies the manager's current recovery decision. The directory
    /// generation also prevents an overlapping stop or shrink from being lost.
    pub(crate) fn recover_while(&self, proceed: impl Fn() -> bool) -> io::Result<bool> {
        let _scan = self.changes.write().expect("directory inventory");
        let generation = {
            let mut state = self.state();
            if state.stopped || state.stats.ready {
                return Ok(state.stats.ready);
            }
            state.stats.scanned = 0;
            state.generation
        };
        let current = || proceed() && self.state().generation == generation;
        if !current() {
            return Ok(false);
        }
        let result = self.inventory(generation, &current);
        if let Ok(Some(used)) = result.as_ref()
            && current()
        {
            let mut state = self.state();
            if state.generation == generation {
                state.stats.used = *used;
                state.stats.ready = self.capacity != 0 && !self.ttl.is_zero();
                return Ok(true);
            }
        }
        self.shrink();
        result.map(|_| false)
    }

    fn inventory(&self, generation: u64, current: &impl Fn() -> bool) -> io::Result<Option<u64>> {
        let mut used = 0_u64;
        for item in fs::read_dir(&self.root)? {
            if !current() {
                return Ok(None);
            }
            let item = item?;
            let path = item.path();
            let Some((id, temporary)) = FileId::parse(&path) else {
                continue;
            };
            if !item.file_type()?.is_file() {
                continue;
            }
            {
                let mut state = self.state();
                state.stats.scanned += 1;
                if temporary && state.pending.contains(&id) {
                    continue;
                }
            }
            let candidate = if temporary {
                None
            } else {
                File::open(&path)
                    .and_then(|mut file| Entry::inspect(id, &mut file))
                    .ok()
            };
            if let Some((key, entry, _)) = candidate
                && key.persistent
                && entry.fresh((self.now)(), self.ttl)
            {
                let mut state = self.state();
                if state.generation != generation {
                    return Ok(None);
                }
                let available = self
                    .capacity
                    .saturating_sub(used)
                    .saturating_sub(state.stats.reserved);
                if entry.len <= available && !state.index.recent.contains_key(&key) {
                    if !state.index.reserve_entry() {
                        return Err(io::Error::from(io::ErrorKind::OutOfMemory));
                    }
                    state.index.insert(key, entry);
                    used += entry.len;
                    continue;
                }
            }
            // Failed cleanup is still occupied. When the file has no reliable
            // metadata, charge its full size until a later inventory succeeds.
            if fs::remove_file(&path).is_err() {
                let len = match candidate {
                    Some((_, entry, _)) => entry.len,
                    None => item.metadata()?.len(),
                };
                used = used.saturating_add(len);
            }
        }
        Ok(Some(used))
    }

    /// A planning hint only. Use read to verify the file and its bytes.
    pub(crate) fn contains(&self, key: PageKey) -> bool {
        let state = self.state();
        state.stats.ready
            && state
                .index
                .recent
                .get(&key)
                .is_some_and(|e| e.fresh((self.now)(), self.ttl))
    }

    pub(crate) fn read(&self, key: PageKey, len: usize, offset: usize, target: &mut [u8]) -> bool {
        if offset > len || target.len() > len - offset {
            return false;
        }
        let entry = {
            let mut state = self.state();
            let Some(entry) = state.index.recent.to_back(&key) else {
                return false;
            };
            *entry
        };
        if entry.len == len as u64
            && entry.fresh((self.now)(), self.ttl)
            && entry.read(&self.root, key, offset, target).unwrap_or(false)
        {
            return true;
        }
        // A concurrent eviction may already have installed a new file.
        if let Ok(_change) = self.changes.try_read() {
            let mut state = self.state();
            if state.index.recent.get(&key) == Some(&entry) {
                state.index.remove(key);
                drop(state);
                self.retire(entry);
            }
        }
        false
    }

    fn retire(&self, entry: Entry) {
        let deleted = fs::remove_file(entry.id.path(&self.root)).is_ok();
        let mut state = self.state();
        state.stats.evictions += 1;
        if deleted {
            state.stats.used -= entry.len;
        }
    }

    pub(crate) fn reserve(self: &Arc<Self>, key: PageKey, len: usize) -> Option<Arc<PageFill>> {
        if len == 0 || len as u64 > self.capacity {
            return None;
        }
        self.reap();
        let _change = self.changes.try_read().ok()?;
        let generation = loop {
            let mut state = self.state();
            let now = (self.now)();
            if !state.stats.ready || self.capacity - state.stats.reserved < len as u64 {
                return None;
            }
            if let Some(entry) = state.index.recent.get(&key) {
                if entry.fresh(now, self.ttl) {
                    return None;
                }
                let expired = state.index.remove(key).expect("expired page");
                drop(state);
                self.retire(expired);
                continue;
            }
            if self.capacity - state.stats.reserved - len as u64 >= state.stats.used {
                state.stats.reserved += len as u64;
                break state.generation;
            }
            let victim = state.index.victim(now, self.ttl)?;
            drop(state);
            self.retire(victim);
        };
        let writing = match Writing::create(&self.root) {
            Ok(writing) => writing,
            Err(_) => {
                let mut state = self.state();
                state.stats.reserved -= len as u64;
                state.stats.fill_failures += 1;
                return None;
            }
        };
        self.state().pending.insert(writing.id);
        Some(Arc::new(PageFill {
            directory: self.clone(),
            key,
            len,
            generation,
            writing: Mutex::new(Some(writing)),
        }))
    }

    // A request may drop the last reference under its scheduling lock.
    // Transfer the file and its charge together, without closing it there.
    pub(crate) fn reap(&self) {
        let Ok(_change) = self.changes.try_read() else {
            return;
        };
        let abandoned = std::mem::take(&mut self.state().abandoned);
        for (id, file, len) in abandoned {
            self.discard(id, file, len);
        }
    }

    fn discard(&self, id: FileId, file: NamedTempFile, len: u64) {
        let deleted = file.close().is_ok();
        let mut state = self.state();
        state.pending.remove(&id);
        state.stats.reserved -= len;
        if !deleted {
            state.stats.used = state.stats.used.saturating_add(len);
        }
    }
}

pub(crate) struct PageFill {
    directory: Arc<Directory>,
    key: PageKey,
    len: usize,
    generation: u64,
    writing: Mutex<Option<Writing>>,
}

impl PageFill {
    #[cfg(test)]
    pub(super) fn replace_destination(&self, destination: File) {
        let mut slot = self.writing.lock().expect("page fill");
        *slot.as_mut().expect("active fill").file.as_file_mut() = destination;
    }

    pub(crate) fn write(&self, offset: usize, data: &[u8]) -> bool {
        let mut slot = self.writing.lock().expect("page fill");
        let Some(writing) = slot.as_mut() else {
            return false;
        };
        if offset <= self.len
            && data.len() <= self.len - offset
            && writing.write(offset, data).is_ok()
        {
            return true;
        }
        let failed = slot.take().expect("active fill");
        drop(slot);
        self.directory.state().stats.fill_failures += 1;
        self.cancel(failed);
        false
    }

    /// A source fragment is complete only after its independent length check.
    pub(crate) fn complete(&self, range: Range<usize>) {
        let mut slot = self.writing.lock().expect("page fill");
        if let Some(writing) = slot.as_mut()
            && writing.complete(range, self.len)
        {
            let ready = slot.take().expect("complete fill");
            drop(slot);
            self.publish(ready);
        }
    }

    pub(crate) fn abort(&self) {
        let writing = self.writing.lock().expect("page fill").take();
        if let Some(writing) = writing {
            self.cancel(writing);
        }
    }

    fn defer(&self, writing: Writing) {
        self.directory
            .state()
            .abandoned
            .push((writing.id, writing.file, self.len as u64));
    }

    fn cancel(&self, writing: Writing) {
        let directory = &self.directory;
        if let Ok(_change) = directory.changes.try_read() {
            directory.discard(writing.id, writing.file, self.len as u64);
        } else {
            self.defer(writing);
        }
    }

    fn publish(&self, mut writing: Writing) {
        let directory = &self.directory;
        let Ok(_change) = directory.changes.try_read() else {
            self.defer(writing);
            return;
        };
        let len = self.len as u64;
        let id = writing.id;
        if directory.state().generation != self.generation {
            directory.discard(id, writing.file, len);
            return;
        }
        let Ok(entry) = writing.seal(self.key, self.len, (directory.now)()) else {
            directory.state().stats.fill_failures += 1;
            directory.discard(id, writing.file, len);
            return;
        };
        let path = id.path(&directory.root);
        if let Err(error) = writing.file.persist_noclobber(&path) {
            directory.state().stats.fill_failures += 1;
            directory.discard(id, error.file, len);
            return;
        }
        let mut state = directory.state();
        state.pending.remove(&id);
        state.stats.reserved -= len;
        state.stats.used += len;
        if state.generation == self.generation && !state.index.recent.contains_key(&self.key) {
            if !state.index.reserve_entry() {
                state.stats.fill_failures += 1;
                drop(state);
                directory.shrink();
                return;
            }
            state.index.insert(self.key, entry);
        } else {
            drop(state);
            if fs::remove_file(path).is_ok() {
                directory.state().stats.used -= len;
            }
        }
    }
}

impl Drop for PageFill {
    fn drop(&mut self) {
        let writing = self.writing.get_mut().expect("page fill").take();
        if let Some(writing) = writing {
            self.directory.observation.run(|| self.defer(writing));
        }
    }
}
