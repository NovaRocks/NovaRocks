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

use std::{cell::UnsafeCell, collections::BTreeMap};

use crate::{
    lane::{
        CoverageError, RecordOwner, RecordRef, RecordRegion, RecordStorePin, ResponsibilityClass,
        accounting::RecordAccounting,
    },
    sync::{Arc, AtomicI64, AtomicU64, Mutex, Ordering, Weak},
};

use super::{AttemptMemoryLimit, MemoryPool, QueryContext};
#[cfg(not(loom))]
use super::{ExceededMemoryLimit, MemoryLimitStatus};

const ROUTE_CLOSED: u64 = 1 << 63;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum MemoryConsumer {
    Stage(u32),
    Named(&'static str),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MemoryConsumerBytes {
    pub consumer: MemoryConsumer,
    pub bytes: u64,
}

type ConsumerKey = (u32, u32);

#[derive(Debug, Default)]
pub(super) struct Consumers(Mutex<BTreeMap<ConsumerKey, Weak<ScopeOwner>>>);

fn key(record: RecordRef) -> ConsumerKey {
    (record.index, record.generation)
}

#[derive(Clone, Debug)]
pub struct MemoryScope(Arc<ScopeOwner>);

#[derive(Debug)]
struct ScopeOwner {
    record: RecordOwner,
    route: Arc<RecordRoute>,
}

#[derive(Debug)]
struct QueryRoute {
    query: QueryContext,
    attempt: Arc<AttemptMemoryLimit>,
    parent: Option<MemoryScope>,
    consumer: MemoryConsumer,
}

/// The allocation record retains this route until its final allocation and
/// slot pin exit. The scope owns the open query path separately.
#[derive(Debug)]
pub(crate) struct RecordRoute {
    pool: Arc<MemoryPool>,
    pub(crate) task_root: RecordRef,
    in_flight: AtomicU64,
    direct: AtomicI64,
    subtree: AtomicI64,
    peak: AtomicU64,
    query: UnsafeCell<Option<QueryRoute>>,
}

// An open-reader count protects shared access to the installed query route.
// Only the owner can close it, and it seals entry before taking the route.
unsafe impl Sync for RecordRoute {}

impl RecordRoute {
    fn new(pool: Arc<MemoryPool>, task_root: RecordRef, query: QueryRoute) -> Self {
        Self {
            pool,
            task_root,
            in_flight: AtomicU64::new(0),
            direct: AtomicI64::new(0),
            subtree: AtomicI64::new(0),
            peak: AtomicU64::new(0),
            query: UnsafeCell::new(Some(query)),
        }
    }

    fn add_subtree(&self, delta: i64) {
        let after = self.subtree.fetch_add(delta, Ordering::AcqRel) + delta;
        if after > 0 {
            self.peak.fetch_max(after as u64, Ordering::Release);
        }
    }

    pub(crate) fn report(&self, delta: i64) {
        if delta == 0 {
            return;
        }
        let entered = self
            .in_flight
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                (state & ROUTE_CLOSED == 0).then(|| state + 1)
            });
        if entered.is_ok() {
            // SAFETY: close waits for the open-reader count to drain.
            let route = unsafe { &*self.query.get() }.as_ref().unwrap();
            self.direct.fetch_add(delta, Ordering::AcqRel);
            self.add_subtree(delta);
            route.report_ancestors(delta);
            route.query.report(&route.attempt, delta);
            self.in_flight.fetch_sub(1, Ordering::AcqRel);
        } else {
            self.pool.report_residual(delta);
        }
    }

    fn close(&self) {
        self.seal();
        while self.in_flight.load(Ordering::Acquire) != ROUTE_CLOSED {
            #[cfg(not(loom))]
            std::thread::yield_now();
            #[cfg(loom)]
            loom::thread::yield_now();
        }
        // SAFETY: all admitted readers have exited and new readers see closed.
        let route = unsafe { &mut *self.query.get() }.take().unwrap();
        let delta = self.direct.swap(0, Ordering::AcqRel);
        debug_assert_eq!(delta, self.subtree.load(Ordering::Acquire));
        self.subtree.store(0, Ordering::Release);
        route.report_ancestors(-delta);
        route.query.transfer_to_residual(delta);
    }

    fn seal(&self) {
        self.in_flight.fetch_or(ROUTE_CLOSED, Ordering::AcqRel);
    }
}

#[cfg(all(test, loom))]
#[test]
fn query_pool_remote_release_racing_seal_leaves_no_old_writer() {
    use crate::{ExternalRef, LocalMemoryManager};

    loom::model(|| {
        let manager = LocalMemoryManager::for_worker(1024, 0, 512).unwrap();
        let query = manager.open_query(ExternalRef::new(8, 9), None).unwrap();
        let pool = manager.pool_handle().unwrap();
        let route = Arc::new(RecordRoute::new(
            pool.clone(),
            RecordRef::NONE,
            QueryRoute {
                query: query.clone(),
                attempt: Arc::new(AttemptMemoryLimit::new()),
                parent: None,
                consumer: MemoryConsumer::Stage(1),
            },
        ));
        route.report(256);
        let other = route.clone();
        let free = loom::thread::spawn(move || other.report(-256));
        route.seal();
        free.join().unwrap();
        assert_eq!(route.in_flight.load(Ordering::Acquire), ROUTE_CLOSED);
        route.close();
        assert_eq!(query.accounted_bytes(), 0);
        assert_eq!(pool.accounted_bytes(), 0);
        assert_eq!(pool.residual_bytes(), 0);
    });
}

#[cfg(all(test, loom))]
#[test]
fn query_pool_last_remote_release_allows_original_record_reclamation() {
    use crate::{
        ExternalRef, LocalMemoryManager,
        lane::{SlotCore, UNATTRIBUTED_RECORDS},
    };

    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(2);
    model.check(|| {
        let manager = LocalMemoryManager::for_worker(1024, 0, 512).unwrap();
        let query = manager.open_query(ExternalRef::new(9, 10), None).unwrap();
        let store = RecordStorePin::owned(UNATTRIBUTED_RECORDS + 32);
        let scope = query
            .open_scope(
                &store,
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Stage(1),
                None,
            )
            .unwrap();
        let reference = scope.record_ref();
        // SAFETY: the scope owns this generation, and this event establishes
        // the outstanding allocation that pins its later remote release.
        unsafe { SlotCore::direct(store.store(), reference, 128, 0, 1) };
        drop(scope);
        assert_eq!(query.accounted_bytes(), 0);
        assert_eq!(manager.pool().unwrap().residual_bytes(), 128);
        assert!(!store.store().reclaim_exact(reference));

        let other = store.clone();
        let release = loom::thread::spawn(move || {
            // SAFETY: this is the one matching release of the live allocation.
            unsafe { SlotCore::direct(other.store(), reference, -128, 0, -1) };
        });
        store.store().reclaim_exact(reference);
        release.join().unwrap();
        assert!(store.store().reclaim_exact(reference));
        assert!(store.store().resolve(reference).is_none());
        assert_eq!(manager.pool().unwrap().accounted_bytes(), 0);
        assert_eq!(manager.pool().unwrap().residual_bytes(), 0);
    });
}

impl QueryRoute {
    fn report_ancestors(&self, delta: i64) {
        let mut parent = self.parent.as_ref();
        while let Some(scope) = parent {
            scope.0.route.add_subtree(delta);
            parent = scope.query_route().parent.as_ref();
        }
    }
}

impl Drop for ScopeOwner {
    fn drop(&mut self) {
        let record = self.record.record();
        debug_assert!(!record.scope_active());
        record.set_class(ResponsibilityClass::Residual);
        record.stop();
        let query = unsafe { &*self.route.query.get() }.as_ref().unwrap();
        query
            .query
            .0
            .consumers
            .0
            .lock()
            .unwrap()
            .remove(&key(self.record.reference()));
        self.route.close();
    }
}

impl QueryContext {
    #[cfg(not(loom))]
    pub fn open_memory_scope(
        &self,
        attempt: &Arc<AttemptMemoryLimit>,
        consumer: MemoryConsumer,
    ) -> Result<MemoryScope, CoverageError> {
        self.open_scope(&RecordStorePin::Global, attempt, consumer, None)
    }

    pub(crate) fn open_scope(
        &self,
        store: &RecordStorePin,
        attempt: &Arc<AttemptMemoryLimit>,
        consumer: MemoryConsumer,
        parent: Option<MemoryScope>,
    ) -> Result<MemoryScope, CoverageError> {
        let record = store.acquire(
            self.id().low(),
            ResponsibilityClass::Query,
            RecordRegion::Funding,
        )?;
        let route = Arc::new(RecordRoute::new(
            self.0.pool.clone(),
            parent
                .as_ref()
                .map_or(record.reference(), |scope| scope.0.route.task_root),
            QueryRoute {
                query: self.clone(),
                attempt: attempt.clone(),
                parent,
                consumer,
            },
        ));
        // SAFETY: nothing has published this exact record generation yet.
        unsafe {
            record
                .record()
                .install_accounting(Arc::new(RecordAccounting::Live(route.clone())));
        }
        let owner = Arc::new(ScopeOwner { record, route });
        self.0
            .consumers
            .0
            .lock()
            .unwrap()
            .insert(key(owner.record.reference()), Arc::downgrade(&owner));
        Ok(MemoryScope(owner))
    }

    pub fn top_consumers(&self) -> Vec<MemoryConsumerBytes> {
        let owners = self
            .0
            .consumers
            .0
            .lock()
            .unwrap()
            .values()
            .filter_map(Weak::upgrade)
            .collect::<Vec<_>>();
        let mut consumers = BTreeMap::<MemoryConsumer, i128>::new();
        for owner in owners {
            let scope = MemoryScope(owner);
            let direct = scope.0.route.direct.load(Ordering::Acquire);
            *consumers.entry(scope.consumer().clone()).or_default() += i128::from(direct);
        }
        let mut consumers: Vec<_> = consumers
            .into_iter()
            .filter_map(|(consumer, bytes)| {
                u64::try_from(bytes)
                    .ok()
                    .filter(|bytes| *bytes != 0)
                    .map(|bytes| MemoryConsumerBytes { consumer, bytes })
            })
            .collect();
        consumers.sort_unstable_by(|a, b| {
            b.bytes
                .cmp(&a.bytes)
                .then_with(|| a.consumer.cmp(&b.consumer))
        });
        consumers.truncate(3);
        consumers
    }
}

impl MemoryScope {
    fn query_route(&self) -> &QueryRoute {
        // SAFETY: this open owner excludes close for the duration of the borrow.
        unsafe { &*self.0.route.query.get() }.as_ref().unwrap()
    }

    pub fn same_scope(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    pub(super) fn attempt(&self) -> &AttemptMemoryLimit {
        &self.query_route().attempt
    }

    pub(super) fn account_growth(&self, delta: i64) {
        if delta < 0 {
            self.0.route.report(delta);
        } else {
            // The conditional Query update has already committed these bytes.
            self.0.route.direct.fetch_add(delta, Ordering::AcqRel);
            self.0.route.add_subtree(delta);
            self.query_route().report_ancestors(delta);
        }
        #[cfg(not(loom))]
        crate::attribution::tls::record_growth(self.0.route.task_root, delta);
    }

    pub fn open_peer(&self, consumer: MemoryConsumer) -> Result<MemoryScope, CoverageError> {
        let route = self.query_route();
        route
            .query
            .open_scope(self.0.record.store_pin(), &route.attempt, consumer, None)
    }

    pub fn open_child(&self, name: &'static str) -> Result<MemoryScope, CoverageError> {
        let route = self.query_route();
        route.query.open_scope(
            self.0.record.store_pin(),
            &route.attempt,
            MemoryConsumer::Named(name),
            Some(self.clone()),
        )
    }

    pub fn consumer(&self) -> &MemoryConsumer {
        &self.query_route().consumer
    }

    pub fn observe(&self) -> MemoryScopeObservation {
        MemoryScopeObservation(self.0.route.clone())
    }

    pub fn accounted_bytes(&self) -> i64 {
        self.0.route.subtree.load(Ordering::Acquire)
    }

    pub fn peak_bytes(&self) -> u64 {
        self.0.route.peak.load(Ordering::Acquire)
    }

    pub fn query(&self) -> &QueryContext {
        &self.query_route().query
    }

    pub(crate) fn prepaid_reporter(&self) -> Arc<RecordRoute> {
        self.0.route.clone()
    }

    pub fn try_prepaid(&self, bytes: u64) -> Result<PrepaidMemory, PrepaidMemoryError> {
        self.try_add_credit(bytes)?;
        Ok(PrepaidMemory {
            route: self.0.route.clone(),
            bytes,
        })
    }

    fn try_add_credit(&self, bytes: u64) -> Result<(), PrepaidMemoryError> {
        if bytes == 0 {
            return Ok(());
        }
        let route = self.query_route();
        let limit = route.query.limit_bytes();
        let refused = |allocated| PrepaidMemoryError::QueryLimit {
            requested: bytes,
            limit,
            allocated,
        };
        let current = route.query.accounted_bytes();
        if bytes > limit || i128::from(current) + i128::from(bytes) > i128::from(limit) {
            return Err(refused(current));
        }
        let delta = i64::try_from(bytes).map_err(|_| PrepaidMemoryError::PoolFull)?;
        let record = &self.0.route;
        if !record.pool.try_credit(delta) {
            return Err(PrepaidMemoryError::PoolFull);
        }
        if let Err(allocated) = route.query.0.bytes.try_credit(delta) {
            record.pool.report(-delta);
            return Err(refused(allocated));
        }
        record.direct.fetch_add(delta, Ordering::AcqRel);
        record.add_subtree(delta);
        route.report_ancestors(delta);
        Ok(())
    }

    pub fn record_ref(&self) -> RecordRef {
        self.0.record.reference()
    }

    #[cfg(not(loom))]
    fn enter(&self) -> Result<ActiveMemoryScope<'_>, CoverageError> {
        use crate::attribution::tls;
        let Some(binding) = tls::install_memory(
            self.record_ref(),
            self.0.route.task_root,
            self.query().identity(),
        ) else {
            return Err(CoverageError::BindingUnavailable);
        };
        Ok(ActiveMemoryScope {
            scope: self,
            binding,
            step_start: 0,
            thread: std::marker::PhantomData,
        })
    }

    /// Run one synchronous unit with this owner installed on the current thread.
    #[cfg(not(loom))]
    pub fn run<T>(&self, run: impl FnOnce() -> T) -> Result<T, CoverageError> {
        let _binding = self.enter()?;
        Ok(run())
    }

    /// Runs one turn with a cursor for the calling thread's ordinary growth.
    #[cfg(not(loom))]
    pub fn run_with_boundaries<T>(
        &self,
        run: impl FnOnce(&mut ActiveMemoryScope<'_>) -> T,
    ) -> Result<T, CoverageError> {
        let mut binding = self.enter()?;
        binding.step_start = crate::attribution::tls::memory_growth(self.record_ref());
        Ok(run(&mut binding))
    }

    #[cfg(not(loom))]
    pub fn limit_status(&self) -> MemoryLimitStatus {
        let route = self.query_route();
        match route.attempt.status() {
            MemoryLimitStatus::Open => {}
            outcome => return outcome,
        }
        let pending = crate::attribution::tls::memory_delta(self.query());
        if pending > 0
            && i128::from(route.query.accounted_bytes()) + i128::from(pending)
                > i128::from(route.query.limit_bytes())
        {
            crate::attribution::tls::flush();
            return route.attempt.status();
        }
        MemoryLimitStatus::Open
    }

    #[cfg(not(loom))]
    pub fn check_limit(&self) -> Result<(), ExceededMemoryLimit> {
        match self.limit_status() {
            MemoryLimitStatus::Exceeded(cause) => Err(cause),
            MemoryLimitStatus::Open => Ok(()),
        }
    }
}

#[must_use]
pub struct ActiveMemoryScope<'a> {
    scope: &'a MemoryScope,
    #[cfg(not(loom))]
    binding: crate::attribution::tls::RestoreMemory,
    #[cfg(not(loom))]
    step_start: i128,
    thread: std::marker::PhantomData<std::rc::Rc<()>>,
}

impl ActiveMemoryScope<'_> {
    pub fn scope(&self) -> &MemoryScope {
        self.scope
    }

    /// Reads the signed ordinary growth since the previous step boundary.
    /// The cursor never publishes a pool delta.
    #[cfg(not(loom))]
    pub fn take_step_growth(&mut self) -> i128 {
        let current = crate::attribution::tls::memory_growth(self.scope.record_ref());
        current - std::mem::replace(&mut self.step_start, current)
    }
}

#[cfg(not(loom))]
impl Drop for ActiveMemoryScope<'_> {
    fn drop(&mut self) {
        crate::attribution::tls::restore_memory(&self.binding);
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PrepaidMemoryError {
    QueryLimit {
        requested: u64,
        limit: u64,
        allocated: i64,
    },
    PoolFull,
}

/// One original prepaid charge. Its debit follows the record to residual
/// when its owner closes. Moving or splitting a charge does not issue credit.
#[derive(Debug)]
#[must_use]
pub struct PrepaidMemory {
    route: Arc<RecordRoute>,
    bytes: u64,
}

impl PrepaidMemory {
    pub const fn bytes(&self) -> u64 {
        self.bytes
    }

    pub fn split(&mut self, bytes: u64) -> Self {
        assert!(bytes <= self.bytes);
        self.bytes -= bytes;
        Self {
            route: self.route.clone(),
            bytes,
        }
    }

    pub(crate) fn merge(&mut self, mut other: Self) {
        assert!(Arc::ptr_eq(&self.route, &other.route));
        self.bytes = self
            .bytes
            .checked_add(other.bytes)
            .expect("live prepaid credits fit the counter");
        other.bytes = 0;
    }

    pub(crate) fn disarm(mut self) {
        self.bytes = 0;
    }

    pub fn refund(&mut self, bytes: u64) {
        assert!(bytes <= self.bytes);
        self.bytes -= bytes;
        self.route.report(-(bytes as i64));
    }
}

/// Prepaid physical backing whose holder also retains the original memory scope.
#[derive(Debug)]
#[must_use]
pub struct WorkBackingCredit {
    credit: PrepaidMemory,
    scope: MemoryScope,
}

impl WorkBackingCredit {
    pub fn for_scope(scope: &MemoryScope, bytes: u64) -> Result<Self, PrepaidMemoryError> {
        Ok(Self {
            credit: scope.try_prepaid(bytes)?,
            scope: scope.clone(),
        })
    }

    pub const fn bytes(&self) -> u64 {
        self.credit.bytes()
    }

    pub fn try_grow(&mut self, bytes: u64) -> Result<(), PrepaidMemoryError> {
        let additional = self.scope.try_prepaid(bytes)?;
        self.credit.merge(additional);
        Ok(())
    }

    pub fn shrink_to(&mut self, bytes: u64) {
        assert!(
            bytes <= self.bytes(),
            "a backing credit cannot grow during shrink"
        );
        self.credit.refund(self.bytes() - bytes);
    }
}

impl Drop for PrepaidMemory {
    fn drop(&mut self) {
        self.route.report(-(self.bytes as i64));
    }
}

/// Passive sampling can outlive the Task's actual memory owner.
#[derive(Clone, Debug)]
pub struct MemoryScopeObservation(Arc<RecordRoute>);

impl MemoryScopeObservation {
    pub fn accounted_bytes(&self) -> i64 {
        self.0.subtree.load(Ordering::Acquire)
    }

    pub fn peak_bytes(&self) -> u64 {
        self.0.peak.load(Ordering::Acquire)
    }
}
