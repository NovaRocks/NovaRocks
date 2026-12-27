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

//! Live worker memory accounting. Query registrations carry no ownership.

use std::{collections::BTreeMap, io, os::unix::net::UnixDatagram};

#[cfg(loom)]
use crate::sync::LoomTryUpdate as _;
use crate::{
    ExternalRef,
    protection::WorkerMemoryLayout,
    sync::{Arc, AtomicI64, AtomicU32, AtomicU64, Mutex, Ordering, Weak},
};

mod growth;
mod limit;
pub use growth::{GrowthError, MemoryGrowth};
use limit::QueryBytes;
pub use limit::{AttemptMemoryLimit, ExceededMemoryLimit, MemoryLimitStatus};

#[derive(Debug)]
pub struct LocalMemoryManager {
    process_bound_bytes: u64,
    service_metadata_bytes: Arc<AtomicU64>,
    worker: Option<WorkerMemory>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PoolMemorySnapshot {
    pub capacity_bytes: u64,
    pub accounted_bytes: i64,
    pub residual_bytes: i64,
    pub query_contexts: usize,
    pub query_accounted_bytes: i128,
}

/// Independent pool and query readings. Concurrent reports and transfers
/// can make individual balances negative or their sum differ from the pool.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkerMemorySnapshot {
    pub capacity_bytes: u64,
    pub accounted_bytes: i64,
    pub residual_bytes: i64,
    pub balances: Vec<(ExternalRef, i64)>,
}

#[derive(Debug)]
struct WorkerMemory {
    layout: WorkerMemoryLayout,
    pool: Arc<MemoryPool>,
    registry: Arc<QueryRegistry>,
}

#[derive(Debug)]
pub enum QueryMemoryError {
    WorkerOnly,
    InvalidLayout,
    LimitMismatch { original: u64, requested: u64 },
    Notification(io::Error),
}

impl std::fmt::Display for QueryMemoryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::WorkerOnly => f.write_str("query memory is available only on a worker"),
            Self::InvalidLayout => f.write_str("worker memory limits exceed the process bound"),
            Self::LimitMismatch {
                original,
                requested,
            } => write!(
                f,
                "query memory limit differs from the frozen limit: {requested} bytes, expected {original} bytes"
            ),
            Self::Notification(error) => write!(f, "memory pool notification: {error}"),
        }
    }
}

impl std::error::Error for QueryMemoryError {}

impl LocalMemoryManager {
    pub fn for_coordinator(process_bound_bytes: u64) -> Self {
        Self {
            process_bound_bytes,
            service_metadata_bytes: Arc::new(AtomicU64::new(0)),
            worker: None,
        }
    }

    pub fn for_worker(
        process_bound_bytes: u64,
        headroom_bytes: u64,
        administrator_limit_bytes: u64,
    ) -> Result<Self, QueryMemoryError> {
        let layout = WorkerMemoryLayout::new(
            process_bound_bytes,
            Some(headroom_bytes),
            Some(administrator_limit_bytes),
        )
        .map_err(|_| QueryMemoryError::InvalidLayout)?;
        Self::from_worker_layout(layout)
    }

    pub fn from_worker_layout(layout: WorkerMemoryLayout) -> Result<Self, QueryMemoryError> {
        let pool = MemoryPool::new(layout.pool_capacity_bytes())
            .map_err(QueryMemoryError::Notification)?;
        Ok(Self {
            process_bound_bytes: layout.process_bound_bytes(),
            service_metadata_bytes: Arc::new(AtomicU64::new(0)),
            worker: Some(WorkerMemory {
                layout,
                pool: Arc::new(pool),
                registry: Arc::new(QueryRegistry::default()),
            }),
        })
    }

    pub const fn process_bound_bytes(&self) -> u64 {
        self.process_bound_bytes
    }

    #[cfg(not(loom))]
    pub fn create_service_observation(&self) -> crate::lane::LaneShards {
        crate::lane::LaneShards::new_service(&self.service_metadata_bytes)
    }

    pub fn observation_metadata_bytes(&self) -> u64 {
        self.service_metadata_bytes.load(Ordering::Acquire)
    }

    pub fn headroom_bytes(&self) -> Option<u64> {
        self.worker
            .as_ref()
            .map(|worker| worker.layout.headroom_bytes())
    }

    pub fn pool(&self) -> Option<&MemoryPool> {
        self.worker.as_ref().map(|worker| &*worker.pool)
    }

    pub fn pool_handle(&self) -> Option<Arc<MemoryPool>> {
        self.worker.as_ref().map(|worker| worker.pool.clone())
    }

    pub fn live_queries(&self) -> usize {
        self.worker
            .as_ref()
            .map_or(0, |worker| worker.registry.entries.lock().unwrap().len())
    }

    pub fn pool_snapshot(&self) -> Option<PoolMemorySnapshot> {
        let worker = self.worker.as_ref()?;
        let accounted = worker.pool.accounted_bytes();
        let residual = worker.pool.residual_bytes();
        Some(PoolMemorySnapshot {
            capacity_bytes: worker.pool.capacity_bytes(),
            accounted_bytes: accounted,
            residual_bytes: residual,
            query_contexts: self.live_queries(),
            query_accounted_bytes: i128::from(accounted) - i128::from(residual),
        })
    }

    /// Sample every live query once, without retaining it in the response.
    pub fn worker_snapshot(&self) -> Option<WorkerMemorySnapshot> {
        let worker = self.worker.as_ref()?;
        let balances = worker
            .registry
            .sample(|query| (query.id, query.bytes.accounted()));
        Some(WorkerMemorySnapshot {
            capacity_bytes: worker.pool.capacity_bytes(),
            accounted_bytes: worker.pool.accounted_bytes(),
            residual_bytes: worker.pool.residual_bytes(),
            balances,
        })
    }

    /// Local victim selection needs the posted balance and the part still
    /// awaiting allocation. Neither reading retains the original query.
    pub fn query_growth_balances(&self) -> Option<Vec<(ExternalRef, i64, u64)>> {
        let worker = self.worker.as_ref()?;
        Some(worker.registry.sample(|query| {
            (
                query.id,
                query.bytes.accounted(),
                query.outstanding.load(Ordering::Acquire),
            )
        }))
    }

    pub fn effective_query_limit(&self, requested_bytes: Option<u64>) -> Option<u64> {
        self.worker
            .as_ref()
            .map(|worker| worker.effective_query_limit(requested_bytes))
    }

    pub fn open_query(
        &self,
        id: ExternalRef,
        requested_bytes: Option<u64>,
    ) -> Result<QueryContext, QueryMemoryError> {
        let worker = self.worker.as_ref().ok_or(QueryMemoryError::WorkerOnly)?;
        let limit = worker.effective_query_limit(requested_bytes);
        QueryRegistry::open(&worker.registry, &worker.pool, id, limit)
    }
}

impl WorkerMemory {
    fn effective_query_limit(&self, requested_bytes: Option<u64>) -> u64 {
        let admin = self.layout.query_memory_limit_per_node_bytes().get();
        requested_bytes.map_or(admin, |requested| requested.min(admin))
    }
}

/// Refunds, residual transfers and expansions advance the same availability
/// version even when no receiver has subscribed.
/// The nonblocking datagram wakes an already parked consumer. A full socket
/// already contains a signal for the consumer to drain.
#[derive(Debug)]
pub struct MemoryPool {
    layout_capacity: u64,
    capacity: AtomicU64,
    accounted: AtomicI64,
    outstanding: AtomicU64,
    residual: AtomicI64,
    decrease_version: AtomicU64,
    task_guarantee_hints: AtomicU32,
    waiters: Arc<AtomicU64>,
    #[cfg(not(miri))]
    signal: UnixDatagram,
    receiver: Mutex<Option<UnixDatagram>>,
}

impl MemoryPool {
    fn new(capacity: u64) -> io::Result<Self> {
        #[cfg(not(miri))]
        let (signal, receiver) = {
            let (signal, receiver) = UnixDatagram::pair()?;
            signal.set_nonblocking(true)?;
            (signal, Some(receiver))
        };
        // Miri checks the raw allocation tails; it cannot open a socket pair.
        #[cfg(miri)]
        let receiver = None;
        Ok(Self {
            layout_capacity: capacity,
            capacity: AtomicU64::new(capacity),
            accounted: AtomicI64::new(0),
            outstanding: AtomicU64::new(0),
            residual: AtomicI64::new(0),
            decrease_version: AtomicU64::new(0),
            task_guarantee_hints: AtomicU32::new(0),
            waiters: Arc::new(AtomicU64::new(0)),
            #[cfg(not(miri))]
            signal,
            receiver: Mutex::new(receiver),
        })
    }

    pub fn capacity_bytes(&self) -> u64 {
        self.capacity.load(Ordering::Acquire)
    }

    /// The Worker publishes one effective capacity from its validated layout.
    /// Shrinking the pool leaves all existing reservations in place.
    pub fn publish_capacity_bytes(&self, bytes: u64) {
        assert!(bytes <= self.layout_capacity);
        if self.capacity.swap(bytes, Ordering::AcqRel) < bytes {
            self.publish_availability();
        }
    }

    pub fn is_full(&self) -> bool {
        i128::from(self.accounted_bytes()) >= i128::from(self.capacity_bytes())
    }

    /// The sole receiver drains this flag before examining registered Task
    /// roots. A concurrent hint may precede its version or its datagram, so
    /// process a set flag even when the observed version has not changed.
    pub fn take_task_guarantee_hints(&self) -> bool {
        self.task_guarantee_hints.swap(0, Ordering::AcqRel) != 0
    }

    pub fn accounted_bytes(&self) -> i64 {
        self.accounted.load(Ordering::Acquire)
    }

    /// Growth balances already included in the pool, pending physical use.
    pub fn outstanding_growth_bytes(&self) -> u64 {
        self.outstanding.load(Ordering::Acquire)
    }

    pub fn residual_bytes(&self) -> i64 {
        self.residual.load(Ordering::Acquire)
    }

    pub fn decrease_version(&self) -> u64 {
        self.decrease_version.load(Ordering::SeqCst)
    }

    /// Hand off the sole receiver to the runtime that wakes parked work.
    pub fn take_decrease_receiver(&self) -> Option<UnixDatagram> {
        self.receiver.lock().unwrap().take()
    }

    pub fn register_decrease_wait(&self) -> PoolDecreaseWait {
        self.waiters.fetch_add(1, Ordering::SeqCst);
        PoolDecreaseWait(self.waiters.clone())
    }

    fn try_credit(&self, delta: i64) -> bool {
        self.accounted
            .try_update(Ordering::AcqRel, Ordering::Acquire, |before| {
                before
                    .checked_add(delta)
                    .filter(|after| i128::from(*after) <= i128::from(self.capacity_bytes()))
            })
            .is_ok()
    }

    fn report(&self, delta: i64) {
        self.accounted.fetch_add(delta, Ordering::AcqRel);
        if delta < 0 {
            self.publish_availability();
        }
    }

    fn publish_availability(&self) {
        self.decrease_version.fetch_add(1, Ordering::SeqCst);
        #[cfg(not(miri))]
        if self.waiters.load(Ordering::SeqCst) != 0 {
            loop {
                match self.signal.send(&[0]) {
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                    _ => break,
                }
            }
        }
    }

    fn report_residual(&self, delta: i64) {
        self.residual.fetch_add(delta, Ordering::AcqRel);
        self.report(delta);
    }
}

#[must_use]
pub struct PoolDecreaseWait(Arc<AtomicU64>);

impl Drop for PoolDecreaseWait {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[derive(Debug)]
struct QueryRegistry {
    entries: Mutex<BTreeMap<ExternalRef, QueryEntry>>,
    generation: AtomicU64,
}

impl Default for QueryRegistry {
    fn default() -> Self {
        Self {
            entries: Mutex::new(BTreeMap::new()),
            generation: AtomicU64::new(1),
        }
    }
}

#[derive(Debug)]
struct QueryEntry {
    generation: u64,
    context: Weak<QueryMemory>,
}

#[derive(Clone, Debug)]
pub struct QueryContext(Arc<QueryMemory>);

#[derive(Debug)]
struct QueryMemory {
    id: ExternalRef,
    generation: u64,
    registry: Weak<QueryRegistry>,
    pool: Arc<MemoryPool>,
    bytes: QueryBytes,
    outstanding: AtomicU64,
    consumers: scope::Consumers,
}

impl QueryRegistry {
    fn sample<T>(&self, read: impl Fn(&QueryMemory) -> T) -> Vec<T> {
        let queries = {
            let entries = self.entries.lock().unwrap();
            let mut queries = Vec::with_capacity(entries.len());
            queries.extend(entries.values().filter_map(|entry| entry.context.upgrade()));
            queries
        };
        // Dropping the last strong reference re-enters the registry.
        queries.into_iter().map(|query| read(&query)).collect()
    }

    fn open(
        registry: &Arc<Self>,
        pool: &Arc<MemoryPool>,
        id: ExternalRef,
        limit: u64,
    ) -> Result<QueryContext, QueryMemoryError> {
        let mut entries = registry.entries.lock().unwrap();
        if let Some(existing) = entries.get(&id).and_then(|entry| entry.context.upgrade()) {
            drop(entries);
            let original = existing.bytes.limit();
            if original != limit {
                return Err(QueryMemoryError::LimitMismatch {
                    original,
                    requested: limit,
                });
            }
            return Ok(QueryContext(existing));
        }
        let generation = registry.generation.fetch_add(1, Ordering::Relaxed);
        let context = Arc::new(QueryMemory {
            id,
            generation,
            registry: Arc::downgrade(registry),
            pool: pool.clone(),
            bytes: QueryBytes::new(limit),
            outstanding: AtomicU64::new(0),
            consumers: scope::Consumers::default(),
        });
        entries.insert(
            id,
            QueryEntry {
                generation,
                context: Arc::downgrade(&context),
            },
        );
        Ok(QueryContext(context))
    }
}

impl Drop for QueryMemory {
    fn drop(&mut self) {
        debug_assert_eq!(self.bytes.accounted(), 0);
        if let Some(registry) = self.registry.upgrade() {
            let mut entries = registry.entries.lock().unwrap();
            if entries
                .get(&self.id)
                .is_some_and(|entry| entry.generation == self.generation)
            {
                entries.remove(&self.id);
            }
        }
    }
}

impl QueryContext {
    pub fn id(&self) -> ExternalRef {
        self.0.id
    }

    pub fn generation(&self) -> u64 {
        self.0.generation
    }

    pub fn pool(&self) -> &MemoryPool {
        &self.0.pool
    }

    pub fn limit_bytes(&self) -> u64 {
        self.0.bytes.limit()
    }

    pub fn accounted_bytes(&self) -> i64 {
        self.0.bytes.accounted()
    }

    pub fn peak_bytes(&self) -> u64 {
        self.0.bytes.peak()
    }

    /// Includes consumption below the current thread publication threshold.
    pub fn outstanding_growth_bytes(&self) -> u64 {
        self.0.outstanding.load(Ordering::Acquire)
    }

    pub(crate) fn consume_growth(&self, bytes: u64) {
        self.0.outstanding.fetch_sub(bytes, Ordering::AcqRel);
        self.0.pool.outstanding.fetch_sub(bytes, Ordering::AcqRel);
    }

    #[cfg(not(loom))]
    pub(crate) fn identity(&self) -> *const () {
        Arc::as_ptr(&self.0).cast()
    }

    pub fn same_query(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    fn report(&self, attempt: &AttemptMemoryLimit, delta: i64) {
        self.0.bytes.report(Some(attempt), delta);
        self.0.pool.report(delta);
    }

    fn transfer_to_residual(&self, delta: i64) {
        self.0.bytes.report(None, -delta);
        self.0.pool.residual.fetch_add(delta, Ordering::AcqRel);
        if delta > 0 {
            self.0.pool.publish_availability();
        }
    }
}

mod scope;
pub(crate) use scope::RecordRoute;
pub use scope::{
    MemoryConsumer, MemoryConsumerBytes, MemoryContextGuard, MemoryTrackingContext,
    MemoryTrackingObservation,
};

#[cfg(all(test, loom))]
#[test]
fn query_pool_open_racing_last_close_keeps_one_live_generation() {
    loom::model(|| {
        let manager = Arc::new(LocalMemoryManager::for_worker(1024, 0, 512).unwrap());
        let id = ExternalRef::new(11, 12);
        let original = manager.open_query(id, None).unwrap();
        let original_generation = original.generation();
        let other = manager.clone();
        let opening = loom::thread::spawn(move || other.open_query(id, Some(512)).unwrap());
        drop(original);
        let installed = opening.join().unwrap();
        let attached = manager.open_query(id, None).unwrap();
        assert!(installed.same_query(&attached));
        assert_eq!(manager.live_queries(), 1);
        assert!(matches!(
            installed.generation() - original_generation,
            0 | 1
        ));
        assert!(matches!(
            manager.open_query(id, Some(256)),
            Err(QueryMemoryError::LimitMismatch {
                original: 512,
                requested: 256
            }),
        ));
        drop(attached);
        drop(installed);
        assert_eq!(manager.live_queries(), 0);
    });
}

#[cfg(test)]
mod tests;
