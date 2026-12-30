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

//! One store per role. Only the directory that owns a fill can publish it.

use novarocks_connector_api::connector::read_stack::ConnectorWorkObservation;
use std::collections::BTreeMap;
use std::io;
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicBool, Ordering},
};

use super::recovery::Recovery;
use super::store::{Directory, DirectorySnapshot, PageFill};
use super::{DiskConfig, DiskCounters, PageKey};

type Submit = dyn Fn(Box<dyn FnOnce() + Send>) + Send + Sync;
pub struct DiskStore {
    pub(super) observation: ConnectorWorkObservation,
    pub(super) submit: Box<Submit>,
    directories: Vec<Arc<Directory>>,
    page_size: u64,
    recovery: Recovery,
    pressure: AtomicBool,
    inventory: Mutex<Weak<()>>,
    pub(super) meters: Mutex<BTreeMap<String, Arc<DiskCounters>>>,
}

impl DiskStore {
    #[cfg(test)]
    pub(super) fn open(config: DiskConfig) -> io::Result<Arc<Self>> {
        Self::open_observed(config, Default::default(), |finish| finish())
    }

    /// Claim the private directories at startup. The role schedules the first
    /// inventory separately so reads can start immediately.
    /// Submit completed fills to the role's service without waiting for a
    /// slot. Dropping the job discards optional copies and keeps their charge
    /// until the next cleanup. No submission retains reader buffers.
    pub fn open_observed(
        config: DiskConfig,
        observation: ConnectorWorkObservation,
        submit: impl Fn(Box<dyn FnOnce() + Send>) + Send + Sync + 'static,
    ) -> io::Result<Arc<Self>> {
        if !(64 * 1024..=15 * 1024 * 1024).contains(&config.page_size) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Disk cache page size must be between 64 KiB and 15 MiB",
            ));
        }
        if config.directories.is_empty()
            || config
                .directories
                .iter()
                .any(|dir| dir.path.as_os_str().is_empty())
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Disk cache requires nonempty directory paths",
            ));
        }
        let ttl = config.effective_ttl();
        let directories = config
            .directories
            .iter()
            .map(|dir| {
                let mut directory = Directory::open(&dir.path, dir.capacity, ttl)?;
                Arc::get_mut(&mut directory)
                    .expect("new directory")
                    .observation = observation.clone();
                Ok(directory)
            })
            .collect::<io::Result<_>>()?;
        Ok(Arc::new(Self {
            observation,
            submit: Box::new(submit),
            directories,
            page_size: config.page_size,
            recovery: Recovery::new(),
            pressure: AtomicBool::new(false),
            inventory: Default::default(),
            meters: Default::default(),
        }))
    }

    /// Optional work borrows the role's runtime. Refuse excess work instead
    /// of retaining an unbounded queue of open temporary files.
    pub fn open_on(
        config: DiskConfig,
        observation: ConnectorWorkObservation,
        spawner: Arc<dyn crate::FileIoSpawner>,
        parallelism: usize,
    ) -> io::Result<Arc<Self>> {
        let permits = Arc::new(tokio::sync::Semaphore::new(parallelism));
        let store = Self::open_observed(config, observation, move |work| {
            let Ok(slot) = permits.clone().try_acquire_owned() else {
                return;
            };
            if let Ok(job) = spawner.spawn(Box::pin(async move {
                let _slot = slot;
                super::read::local_io(work);
            })) {
                job.detach();
            }
        })?;
        store.resume();
        Ok(store)
    }

    pub fn capacity(&self) -> u64 {
        self.directories
            .iter()
            .fold(0u64, |sum, dir| sum.saturating_add(dir.capacity()))
    }

    /// The Worker signals the same pressure transition used for allocator
    /// reclamation. A missing sample does not clear an earlier suspension.
    pub fn set_pressure(self: &Arc<Self>, high: bool) {
        if high != self.pressure.swap(high, Ordering::AcqRel) {
            if high { self.shrink() } else { self.resume() }
        }
    }

    pub(super) fn resume(self: &Arc<Self>) {
        if self.pressure.load(Ordering::Acquire)
            || !self.directories.iter().any(|dir| dir.needs_inventory())
        {
            return;
        }
        let token = Arc::new(());
        {
            let mut current = self.inventory.lock().expect("inventory job");
            if current.upgrade().is_some() {
                return;
            }
            *current = Arc::downgrade(&token);
        }
        let store = Arc::downgrade(self);
        (self.submit)(Box::new(move || {
            let _token = token;
            if let Some(store) = store.upgrade() {
                let _ = store.recover();
            }
        }));
    }

    pub fn page_size(&self) -> u64 {
        self.page_size
    }

    /// Snapshots follow configuration order. A directory with an incomplete
    /// inventory cannot admit new fills, even if its last balance shows space.
    pub fn snapshot(&self) -> Vec<DirectorySnapshot> {
        self.directories.iter().map(|dir| dir.snapshot()).collect()
    }

    /// Run on a role-owned background job at startup or after pressure clears.
    pub fn recover(&self) -> io::Result<()> {
        self.observation.run(|| {
            self.recovery
                .run_if(&self.directories, || !self.pressure.load(Ordering::Acquire))
        })
    }

    /// Release indexes without waiting for I/O or forgetting in-flight charges.
    pub fn shrink(&self) {
        self.recovery.suspend(&self.directories, false);
    }

    /// Permanently stop admission and inventory. Existing operations retain
    /// their directory references until their own readers or writers exit.
    pub fn stop(&self) {
        self.recovery.suspend(&self.directories, true);
    }

    /// Only a planning hint. The owning directory grants the actual space.
    pub(crate) fn can_fill(&self, len: usize) -> bool {
        len != 0
            && len as u64 <= self.page_size
            && self
                .directories
                .iter()
                .any(|dir| dir.capacity() >= len as u64 && dir.ready())
    }

    pub(super) fn may_expand(&self, key: PageKey, len: u64) -> bool {
        self.owner(key, len)
            .is_some_and(|owner| owner.has_room_for(len))
    }

    pub(crate) fn read(&self, key: PageKey, len: usize, offset: usize, target: &mut [u8]) -> bool {
        // Capacities or ordering may have changed since the page was written.
        self.directories
            .iter()
            .any(|dir| dir.ready() && dir.read(key, len, offset, target))
    }

    pub(crate) fn reserve(&self, key: PageKey, len: usize) -> Option<Arc<PageFill>> {
        if len == 0 || len as u64 > self.page_size {
            return None;
        }
        let owner = self.owner(key, len as u64)?;
        if !owner.ready()
            || self
                .directories
                .iter()
                .any(|dir| !Arc::ptr_eq(owner, dir) && dir.contains(key))
        {
            return None;
        }
        owner.reserve(key, len)
    }

    // Weight by configured body bytes, excluding directories too small for this
    // page. A busy or recovering owner skips the fill. Routing by free space
    // instead could send two simultaneous writers of the same page to two disks.
    fn owner(&self, key: PageKey, len: u64) -> Option<&Arc<Directory>> {
        let eligible = self.directories.iter().filter(|dir| dir.capacity() >= len);
        let total: u128 = eligible.clone().map(|dir| u128::from(dir.capacity())).sum();
        if total == 0 {
            return None;
        }
        let prefix = key
            .digest
            .first_chunk()
            .expect("128-bit page digest prefix");
        let mut slot = u128::from_le_bytes(*prefix) % total;
        for dir in eligible {
            let capacity = u128::from(dir.capacity());
            if slot < capacity {
                return Some(dir);
            }
            slot -= capacity;
        }
        unreachable!("the slot is inside the sum of eligible capacities")
    }
}
