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

//! Stable ordinary-delivery groups and their allocation-side lifetime.
use super::RecordRef;
use crate::sync::{Arc, AtomicPtr, AtomicU32, AtomicU64, Mutex, Ordering};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::UnsafeCell;
use std::{fmt, ptr};

const COMMITTED: u64 = 1 << 63;
const BYTES: u64 = COMMITTED - 1;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeliveryError {
    RecordsExhausted { limit: u32 },
    RecordStorageUnavailable,
    BindingUnavailable,
    WorkStopped,
    CommitmentOverflow,
    CoverageIncomplete,
    DecisionRequired,
}

impl fmt::Display for DeliveryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::RecordsExhausted { .. } => "ordinary delivery record capacity is exhausted",
            Self::RecordStorageUnavailable => "ordinary delivery record storage is unavailable",
            Self::BindingUnavailable => "ordinary delivery scope cannot be installed",
            Self::WorkStopped => "ordinary delivery Work no longer accepts production",
            Self::CommitmentOverflow => "ordinary delivery commitment is out of range",
            Self::CoverageIncomplete => "ordinary delivery did not cover all growth",
            Self::DecisionRequired => "governed delivery must pass the original Work decision",
        })
    }
}

impl std::error::Error for DeliveryError {}

/// The original Work retains this cell. Each occupied group holds a separate
/// reference, allowing refunds after the Work stops and its owner exits.
#[derive(Clone, Debug)]
pub struct DeliveryAccount(Arc<Commitment>);

#[derive(Debug, Default)]
struct Commitment {
    bytes: AtomicU64,
    coverage_faults: AtomicU64,
    governed: bool,
    retired: AtomicU64,
    scopes: AtomicU64,
}

impl DeliveryAccount {
    pub(crate) fn same_origin(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    pub fn new() -> Self {
        Self(Arc::new(Commitment::default()))
    }

    pub(crate) fn governed() -> Self {
        Self(Arc::new(Commitment {
            governed: true,
            ..Commitment::default()
        }))
    }

    pub(crate) fn charge(&self, bytes: u64, limit: u64) -> Result<u64, u64> {
        let mut before = self.committed_bytes();
        loop {
            let Some(checked) = before.checked_add(bytes) else {
                return Err(u64::MAX);
            };
            if checked > limit {
                return Err(checked);
            }
            match self.0.bytes.compare_exchange_weak(
                before,
                checked,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(checked),
                Err(current) => before = current,
            }
        }
    }

    pub(crate) fn refund(&self, bytes: u64) {
        self.0.refund(bytes);
    }

    pub(crate) fn close_scopes(&self) {
        // The high bit fences admission against the original retirement.
        self.0.scopes.fetch_or(COMMITTED, Ordering::AcqRel);
    }

    pub(crate) fn has_active_scopes(&self) -> bool {
        self.0.scopes.load(Ordering::Acquire) & BYTES != 0
    }

    pub(crate) fn mark_retired(&self) {
        self.0.retired.store(1, Ordering::Release);
    }

    pub fn committed_bytes(&self) -> u64 {
        self.0.bytes.load(Ordering::Acquire)
    }

    pub fn coverage_faults(&self) -> u64 {
        self.0.coverage_faults.load(Ordering::Acquire)
    }
}

impl Default for DeliveryAccount {
    fn default() -> Self {
        Self::new()
    }
}

impl Commitment {
    fn credit(&self, bytes: u64) -> Result<(), DeliveryError> {
        self.bytes
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |balance| {
                balance.checked_add(bytes)
            })
            .map(|_| ())
            .map_err(|_| DeliveryError::CommitmentOverflow)
    }

    fn refund(&self, bytes: u64) {
        self.bytes.fetch_sub(bytes, Ordering::AcqRel);
    }
}

struct DeliveryRecord {
    // Publication and release are ordered by this one word. A release that
    // sees COMMITTED must refund the original Work before returning its pin.
    status: AtomicU64,
    pins: AtomicU64,
    generation: AtomicU32,
    account: UnsafeCell<Option<DeliveryAccount>>,
}

// SAFETY: allocation access requires an existing owner or backing pin. The
// serialized control plane replaces account only after all these pins exit.
unsafe impl Sync for DeliveryRecord {}

impl DeliveryRecord {
    fn vacant() -> Self {
        Self {
            status: AtomicU64::new(0),
            pins: AtomicU64::new(0),
            generation: AtomicU32::new(0),
            account: UnsafeCell::new(None),
        }
    }

    fn status(&self) -> u64 {
        self.status.load(Ordering::Acquire)
    }

    // A source pin from the caller protects both the generation and account.
    unsafe fn account(&self) -> &Commitment {
        // SAFETY: the caller holds a pin and initialization was published.
        unsafe { &(*self.account.get()).as_ref().unwrap_unchecked().0 }
    }

    unsafe fn adjust(&self, delta: i64, update_commitment: bool) {
        if delta == 0 {
            return;
        }
        let previous = self
            .status
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |status| {
                (status & BYTES)
                    .checked_add_signed(delta)
                    .filter(|bytes| *bytes <= BYTES)
                    .map(|bytes| bytes | (status & COMMITTED))
            });
        // SAFETY: the caller's live owner or backing pin is retained.
        let account = unsafe { self.account() };
        match previous {
            Ok(status) if update_commitment && status & COMMITTED != 0 => {
                if delta < 0 {
                    account.refund(delta.unsigned_abs());
                } else if account.credit(delta as u64).is_err() {
                    account.coverage_faults.fetch_add(1, Ordering::Relaxed);
                }
            }
            Err(_) => {
                account.coverage_faults.fetch_add(1, Ordering::Relaxed);
            }
            Ok(_) => {}
        }
    }

    unsafe fn commit(&self, mut reserved: u64) -> Result<u64, DeliveryError> {
        // SAFETY: the unique prepared owner retains this source through commit.
        let account = unsafe { self.account() };
        loop {
            let live = self.status();
            debug_assert_eq!(live & COMMITTED, 0);
            if live > reserved {
                if let Err(error) = account.credit(live - reserved) {
                    account.refund(reserved);
                    return Err(error);
                }
                reserved = live;
            }
            // A release before this CAS reduces the amount accepted. A release
            // after it will debit the prepaid account directly.
            if self
                .status
                .compare_exchange(live, live | COMMITTED, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                account.refund(reserved - live);
                return Ok(live);
            }
        }
    }
}

const SLOTS: usize = if cfg!(loom) { 4 } else { 256 };
const SEGMENTS: usize = if cfg!(loom) { 2 } else { 1024 };
pub(crate) const RECORD_CAPACITY: u32 = (SLOTS * SEGMENTS) as u32;
type Segment = [DeliveryRecord; SLOTS];
const FREE_WORDS: usize = (RECORD_CAPACITY as usize).div_ceil(u64::BITS as usize);

/// A bounded-prefix observation. Allocator threads can release backing while
/// this sample is in progress.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DeliveryRecordSnapshot {
    pub capacity: u32,
    pub issued: u32,
    pub pinned: u32,
    pub backed: u32,
    pub retired_with_backing: u32,
    pub pins: u64,
    pub requested_bytes: u64,
}

pub(crate) struct DeliveryStore {
    segments: [AtomicPtr<Segment>; SEGMENTS],
    retired: [AtomicU64; FREE_WORDS],
    control: Mutex<Control>,
    capacity: u32,
    published_segments: AtomicU32,
}

#[derive(Default)]
struct Control {
    published: u32,
    cursor: u32,
}

impl DeliveryStore {
    #[cfg(not(loom))]
    const fn new(capacity: u32) -> Self {
        Self {
            segments: [const { AtomicPtr::new(ptr::null_mut()) }; SEGMENTS],
            retired: [const { AtomicU64::new(0) }; FREE_WORDS],
            control: Mutex::new(Control {
                published: 0,
                cursor: 0,
            }),
            capacity,
            published_segments: AtomicU32::new(0),
        }
    }

    #[cfg(loom)]
    fn new(capacity: u32) -> Self {
        Self {
            segments: std::array::from_fn(|_| AtomicPtr::new(ptr::null_mut())),
            retired: std::array::from_fn(|_| AtomicU64::new(0)),
            control: Mutex::new(Control::default()),
            capacity,
            published_segments: AtomicU32::new(0),
        }
    }

    fn slot(&self, index: u32) -> Option<&DeliveryRecord> {
        let index = index as usize;
        let segment = self.segments.get(index / SLOTS)?.load(Ordering::Acquire);
        if segment.is_null() {
            return None;
        }
        // SAFETY: segments are initialized before publication and never move.
        Some(unsafe { &(*segment)[index % SLOTS] })
    }

    fn ensure_segment(&self, index: u32) -> Result<(), DeliveryError> {
        let slot = &self.segments[index as usize / SLOTS];
        if !slot.load(Ordering::Acquire).is_null() {
            return Ok(());
        }
        // SAFETY: control is serialized and the exact segment layout is used.
        let segment = unsafe { System.alloc(Layout::new::<Segment>()) }.cast::<Segment>();
        if segment.is_null() {
            return Err(DeliveryError::RecordStorageUnavailable);
        }
        for offset in 0..SLOTS {
            // SAFETY: each slot is aligned, within this segment, and written once.
            unsafe {
                segment
                    .cast::<DeliveryRecord>()
                    .add(offset)
                    .write(DeliveryRecord::vacant())
            };
        }
        slot.store(segment, Ordering::Release);
        self.published_segments.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn acquire(&self, account: &DeliveryAccount) -> Result<GroupOwner<'_>, DeliveryError> {
        let mut control = self.control.lock().unwrap();
        let words = (control.published as usize).div_ceil(u64::BITS as usize);
        let scan = if control.published == self.capacity {
            words
        } else {
            words.min(4)
        };
        let reusable = (0..scan).find_map(|offset| {
            let word = (control.cursor as usize + offset) % words;
            let retired = &self.retired[word];
            loop {
                let mask = retired.load(Ordering::Acquire);
                if mask == 0 {
                    return None;
                }
                let bit = mask.trailing_zeros();
                retired.fetch_and(!(1 << bit), Ordering::AcqRel);
                let index = word as u32 * u64::BITS + bit;
                let record = self.slot(index).expect("published retired record");
                if record.generation.load(Ordering::Relaxed) < u32::MAX {
                    return Some(index);
                }
                // This index is permanently quarantined.
            }
        });
        let index = match reusable {
            Some(index) => index,
            None if control.published == self.capacity => {
                return Err(DeliveryError::RecordsExhausted {
                    limit: self.capacity,
                });
            }
            None => {
                let index = control.published;
                self.ensure_segment(index)?;
                control.published += 1;
                index
            }
        };
        control.cursor = index / u64::BITS;
        let record = self.slot(index).expect("published delivery record");
        let generation = record.generation.load(Ordering::Relaxed) + 1;
        record.status.store(0, Ordering::Relaxed);
        // SAFETY: the serialized control plane confirmed no remaining pins.
        let previous = unsafe { (*record.account.get()).replace(account.clone()) };
        record.generation.store(generation, Ordering::Relaxed);
        record.pins.store(1, Ordering::Release);
        drop(control);
        drop(previous);
        Ok(GroupOwner {
            store: self,
            reference: RecordRef { index, generation },
        })
    }

    fn resolve(&self, reference: RecordRef) -> &DeliveryRecord {
        let record = self.slot(reference.index).expect("live delivery source");
        debug_assert_eq!(
            record.generation.load(Ordering::Acquire),
            reference.generation
        );
        record
    }

    // Call only with a scope or allocation pin for the exact source. The
    // backing's pin is published before the allocation can escape to a peer.
    pub(crate) unsafe fn retain(&self, reference: RecordRef) {
        self.resolve(reference).pins.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) unsafe fn release(&self, reference: RecordRef) {
        if self.resolve(reference).pins.fetch_sub(1, Ordering::AcqRel) == 1 {
            let word = reference.index / u64::BITS;
            let bit = reference.index % u64::BITS;
            self.retired[word as usize].fetch_or(1 << bit, Ordering::Release);
        }
    }

    pub(crate) unsafe fn is_committed(&self, reference: RecordRef) -> bool {
        self.resolve(reference).status() & COMMITTED != 0
    }

    pub(crate) unsafe fn same_account(&self, a: RecordRef, b: RecordRef) -> bool {
        // SAFETY: the original scope/backing keeps both source records live.
        unsafe { ptr::eq(self.resolve(a).account(), self.resolve(b).account()) }
    }

    pub(crate) unsafe fn adjust(&self, reference: RecordRef, delta: i64, update_commitment: bool) {
        // SAFETY: caller holds the exact source.
        unsafe { self.resolve(reference).adjust(delta, update_commitment) };
    }

    pub(crate) unsafe fn flag_coverage(&self, reference: RecordRef) {
        // SAFETY: caller holds the original backing pin.
        unsafe { self.resolve(reference).account() }
            .coverage_faults
            .fetch_add(1, Ordering::Relaxed);
    }

    fn metadata_bytes(&self) -> usize {
        size_of::<Self>() + self.segment_bytes()
    }

    fn segment_bytes(&self) -> usize {
        self.published_segments.load(Ordering::Relaxed) as usize * size_of::<Segment>()
    }

    #[cfg(not(loom))]
    fn sample(&self) -> ([i128; 3], DeliveryRecordSnapshot) {
        let upper = self.control.lock().unwrap().published;
        let mut tagged = [0; 3];
        let mut records = DeliveryRecordSnapshot {
            capacity: self.capacity,
            issued: upper,
            requested_bytes: self.metadata_bytes() as u64,
            ..DeliveryRecordSnapshot::default()
        };
        for start in (0..upper).step_by(SLOTS) {
            // Pin the serialized record ownership for one segment at a time.
            // Hooks publish their independent byte samples without this lock.
            let _control = self.control.lock().unwrap();
            let end = upper.min(start + SLOTS as u32);
            for index in start..end {
                let record = self.slot(index).expect("published delivery record");
                let pins = record.pins.load(Ordering::Acquire);
                records.pins += pins;
                records.pinned += u32::from(pins != 0);
                let bytes = record.status() & BYTES;
                if bytes == 0 {
                    continue;
                }
                records.backed += 1;
                // SAFETY: the control lock prevents replacement of the
                // installed account until this sample leaves the segment.
                let account = unsafe { record.account() };
                let class = if account.governed {
                    usize::from(account.retired.load(Ordering::Acquire) != 0)
                } else {
                    2
                };
                records.retired_with_backing += u32::from(class == 1);
                tagged[class] += i128::from(bytes);
            }
        }
        (tagged, records)
    }
}

impl Drop for DeliveryStore {
    fn drop(&mut self) {
        for slot in &self.segments {
            let segment = slot.load(Ordering::Relaxed);
            if !segment.is_null() {
                // SAFETY: exclusive store ownership and exact initialized layout.
                unsafe {
                    ptr::drop_in_place(segment);
                    System.dealloc(segment.cast(), Layout::new::<Segment>());
                }
            }
        }
    }
}

struct GroupOwner<'a> {
    store: &'a DeliveryStore,
    reference: RecordRef,
}

impl Drop for GroupOwner<'_> {
    fn drop(&mut self) {
        // SAFETY: this owner holds exactly one pin.
        unsafe { self.store.release(self.reference) };
    }
}

#[cfg(not(loom))]
pub(crate) static DELIVERY_STORE: DeliveryStore = DeliveryStore::new(RECORD_CAPACITY);

/// Started by the original producer before any ordinary allocation.
#[cfg(not(loom))]
#[must_use]
pub struct DeliveryGroup(GroupOwner<'static>);

#[cfg(not(loom))]
impl DeliveryGroup {
    pub fn prepare(account: &DeliveryAccount) -> Result<Self, DeliveryError> {
        DELIVERY_STORE.acquire(account).map(Self)
    }

    /// Synchronous only. An independently published product takes another
    /// group. A nested borrow can continue the currently installed group.
    pub fn scope<R>(&mut self, run: impl FnOnce() -> R) -> Result<R, DeliveryError> {
        let record = self.0.store.resolve(self.0.reference);
        // SAFETY: the group's owner pin outlives this synchronous scope.
        let account = unsafe { record.account() };
        account
            .scopes
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                (state < BYTES).then(|| state + 1)
            })
            .map_err(|_| DeliveryError::WorkStopped)?;
        struct Exit<'a>(&'a AtomicU64);
        impl Drop for Exit<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::Release);
            }
        }
        let _exit = Exit(&account.scopes);
        crate::attribution::with_delivery(self.0.reference, run)
    }

    pub fn seal(self) -> PreparedDelivery {
        PreparedDelivery(self.0)
    }
}

#[cfg(not(loom))]
pub fn delivery_metadata_bytes() -> usize {
    DELIVERY_STORE.metadata_bytes()
}

#[cfg(not(loom))]
pub(crate) const DELIVERY_METADATA_BUDGET_BYTES: u64 =
    (size_of::<DeliveryStore>() + SEGMENTS * size_of::<Segment>()) as u64;

#[cfg(not(loom))]
pub(crate) fn delivery_readout() -> ([i128; 3], DeliveryRecordSnapshot, usize) {
    let (tagged, records) = DELIVERY_STORE.sample();
    (
        tagged,
        records,
        records.requested_bytes as usize - size_of::<DeliveryStore>(),
    )
}

/// A sealed group cannot produce through its scope. The original publisher
/// retains this obligation through the visibility decision.
#[cfg(not(loom))]
#[must_use]
pub struct PreparedDelivery(GroupOwner<'static>);

#[cfg(not(loom))]
impl PreparedDelivery {
    pub fn live_bytes(&self) -> u64 {
        self.0.store.resolve(self.0.reference).status() & BYTES
    }

    pub fn publish(self) -> Result<u64, DeliveryError> {
        let record = self.0.store.resolve(self.0.reference);
        // SAFETY: this owns the unique sealed group and holds its source pin.
        let account = unsafe { record.account() };
        if account.governed {
            return Err(DeliveryError::DecisionRequired);
        }
        if account.coverage_faults.load(Ordering::Acquire) != 0 {
            return Err(DeliveryError::CoverageIncomplete);
        }
        unsafe { record.commit(0) }
    }

    pub(crate) fn belongs_to(&self, account: &DeliveryAccount) -> bool {
        // SAFETY: the prepared group retains the exact owner.
        let origin = unsafe { self.0.store.resolve(self.0.reference).account() };
        ptr::eq(origin, &*account.0)
    }

    /// The original Work holds the leaf through this conversion. Any credit
    /// already charged to this exact group is included in reserved.
    pub(crate) fn commit_reserved(self, reserved: u64) -> Result<u64, DeliveryError> {
        // SAFETY: the original sealed owner can only be consumed once.
        unsafe { self.0.store.resolve(self.0.reference).commit(reserved) }
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    #[test]
    fn readout_keeps_physical_bytes_with_query_until_actual_retirement_then_residual() {
        let store = DeliveryStore::new(4);
        let owner = DeliveryAccount::governed();
        let group = store.acquire(&owner).unwrap();
        unsafe { store.adjust(group.reference, 520, true) };
        owner.close_scopes();
        assert_eq!(store.sample().0, [520, 0, 0]);
        owner.mark_retired();
        assert_eq!(store.sample().0, [0, 520, 0]);
        assert_eq!(store.sample().1.retired_with_backing, 1);
        unsafe { store.adjust(group.reference, -520, true) };
        drop(group);
        assert_eq!(store.sample().0, [0, 0, 0]);
        assert_eq!(store.sample().1.pins, 0);
    }

    #[test]
    fn retained_groups_exhaust_storage_without_invalidating_an_existing_owner() {
        let store = DeliveryStore::new(4);
        let a = DeliveryAccount::new();
        let b = DeliveryAccount::new();

        let b_group = store.acquire(&b).unwrap();
        let mut retained = Vec::new();
        for _ in 0..3 {
            let owner = store.acquire(&a).unwrap();
            let reference = owner.reference;
            unsafe {
                store.retain(reference);
                store.adjust(reference, 520, true);
                assert_eq!(store.resolve(reference).commit(0).unwrap(), 520);
            }
            retained.push(reference);
        }
        assert!(matches!(
            store.acquire(&b),
            Err(DeliveryError::RecordsExhausted { .. })
        ));
        unsafe {
            store.retain(b_group.reference);
            store.adjust(b_group.reference, 608, true);
            assert_eq!(store.resolve(b_group.reference).commit(0).unwrap(), 608);
        }
        assert_eq!(b.committed_bytes(), 608);
        assert!(matches!(
            store.acquire(&b),
            Err(DeliveryError::RecordsExhausted { .. })
        ));

        let original = retained.pop().unwrap();
        unsafe {
            store.adjust(original, -520, true);
            store.release(original);
        }
        let replacement = store.acquire(&b).unwrap();
        assert_eq!(replacement.reference.index, original.index);
        assert_eq!(replacement.reference.generation, original.generation + 1);
        assert_eq!(a.committed_bytes(), 1040);
        for original in retained {
            unsafe {
                store.adjust(original, -520, true);
                store.release(original);
            }
        }
        unsafe {
            store.adjust(b_group.reference, -608, true);
            store.release(b_group.reference);
        }
        assert_eq!(a.committed_bytes(), 0);
        assert_eq!(b.committed_bytes(), 0);
    }
}

#[cfg(all(test, loom))]
pub(crate) fn delivery_release_racing_commit() {
    use loom::{sync::Arc as Shared, thread};
    let store = Shared::new(DeliveryStore::new(2));
    let work = DeliveryAccount::new();
    let first = store.acquire(&work).unwrap();
    let second = store.acquire(&work).unwrap();
    let first_ref = first.reference;
    let second_ref = second.reference;

    // Actual backing pins outlive the producer obligations. Each participant
    // consumes its original rights, with two publishers sharing one Work.
    unsafe {
        for (source, bytes) in [(first_ref, 520), (second_ref, 640)] {
            store.retain(source);
            store.adjust(source, bytes, true);
        }
        store.retain(second_ref);
        assert!(store.same_account(first_ref, second_ref));
        assert!(!store.is_committed(first_ref));
    }
    let freeing = Shared::clone(&store);
    let free = thread::spawn(move || unsafe {
        freeing.adjust(first_ref, -520, true);
        freeing.release(first_ref);
        freeing.adjust(second_ref, -640, true);
        freeing.release(second_ref);
    });
    let publishing = Shared::clone(&store);
    let publish = thread::spawn(move || unsafe {
        let _ = publishing.resolve(second_ref).commit(0).unwrap();
        publishing.release(second_ref);
    });

    // Both record generations are still held by their originals.
    assert!(matches!(
        store.acquire(&work),
        Err(DeliveryError::RecordsExhausted { .. })
    ));
    unsafe { store.resolve(first_ref).commit(0).unwrap() };
    drop(first);
    free.join().unwrap();
    publish.join().unwrap();
    assert_eq!(work.committed_bytes(), 0);
    assert_eq!(work.coverage_faults(), 0);
    drop(second);
    let next = store.acquire(&work).unwrap();
    assert_eq!(next.reference.index, first_ref.index);
    assert_eq!(next.reference.generation, first_ref.generation + 1);
}
