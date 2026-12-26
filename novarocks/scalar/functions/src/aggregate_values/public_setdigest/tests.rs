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

//! Inspect the exact/sampled transition, the separate HLL allocation, and
//! the private staged replacements discarded on cancellation and refusal.

use super::*;
use crate::UnaccountedAggregateStateAllocator;
use sha2::{Digest, Sha256};
use std::{
    alloc::Layout,
    ptr::NonNull,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

const SINGLE: &str = "0108000000020B01008129E1300020000001000000B28F7F259329E1300100";
const SATURATED: &str = "0108000000020B01008129E1300020000001000000B28F7F259329E130FF7F";
const SINGLE_HLL: &str = "020B01008129E130";
const SINGLE_HASH: i64 = 3522142095546486706;

struct Control;

impl KernelEvaluationControl for Control {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        assert!(units <= MAX_UNOBSERVED_KERNEL_WORK);
        Ok(())
    }

    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("SetDigest does not wait")
    }
}

fn longs(values: impl IntoIterator<Item = i64>) -> PublicSetDigest {
    let mut state =
        PublicSetDigest::new(Arc::new(UnaccountedAggregateStateAllocator), &Control).unwrap();
    for value in values {
        state.add_long(value, &Control).unwrap();
    }
    state
}

fn read(bytes: &[u8]) -> PublicSetDigest {
    PublicSetDigest::from_bytes(
        bytes,
        Arc::new(UnaccountedAggregateStateAllocator),
        &Control,
    )
    .unwrap()
}

fn hex(value: &str) -> Vec<u8> {
    hex::decode(value).unwrap()
}

fn entries(digest: &PublicSetDigest) -> Vec<(i64, i16)> {
    digest
        .hash_counts()
        .iter()
        .map(|entry| (entry.key, entry.count))
        .collect()
}

fn foreign(max_hashes: i32, hll: &[u8], entries: &[(i64, i16)]) -> Vec<u8> {
    let mut bytes = vec![1];
    bytes.extend_from_slice(&(hll.len() as i32).to_le_bytes());
    bytes.extend_from_slice(hll);
    bytes.extend_from_slice(&max_hashes.to_le_bytes());
    bytes.extend_from_slice(&(entries.len() as i32).to_le_bytes());
    for &(key, _) in entries {
        bytes.extend_from_slice(&key.to_le_bytes());
    }
    for &(_, count) in entries {
        bytes.extend_from_slice(&count.to_le_bytes());
    }
    bytes
}

#[test]
fn setdigest_trino484_signed_bottom_keys_and_capacity_boundary() {
    let mut digest = longs(1..=8190);
    for (end, expected, sampled, length, sha) in [
        (
            8191,
            8191,
            8191,
            82952,
            "137FFE063E85D68C5958C550E31F2B644FB9DDBCC0D53D89EE97505A36A8F69E",
        ),
        (
            8192,
            8193,
            8192,
            82962,
            "3241F9894B3A4097587CEF8BD0656F1AC5B64827FD4D93541230E559A825FDE6",
        ),
        (
            8193,
            8193,
            8192,
            82962,
            "900DFCFC970175D4679E36EB5E838CABE044A8A74C90FE821F969DED12BDA677",
        ),
    ] {
        digest.add_long(end, &Control).unwrap();
        assert_eq!(digest.is_exact(), end == 8191);
        assert_eq!(digest.cardinality(&Control), Ok(expected));
        assert_eq!(digest.hash_counts().len(), sampled);
        let value = digest.serialize(&Control).unwrap();
        assert_eq!(value.len(), length);
        assert_eq!(hex::encode_upper(Sha256::digest(&value)), sha);
        assert_eq!(
            read(&value).serialize(&Control).unwrap().as_slice(),
            &value[..]
        );
    }
    let keys = longs([-1, 0, 1, 2, 3]);
    assert_eq!(
        entries(&keys),
        [
            (-6853156495446839949, 1),
            (-2447670524089286488, 1),
            (19144387141682250, 1),
            (2945182322382062539, 1),
            (6574508035858270988, 1),
        ]
    );
}

#[test]
fn setdigest_trino484_merge_keeps_destination_capacity_and_saturates_counts() {
    let hll = hex(SINGLE_HLL);
    let mut left = read(&foreign(3, &hll, &[(-3, 1), (2, i16::MAX)]));
    let right = foreign(4, &hll, &[(-4, 2), (-3, 2), (1, 1), (2, 1)]);
    left.merge_bytes(&right, &Control).unwrap();
    assert_eq!(left.max_hashes, 3);
    assert_eq!(entries(&left), [(-4, 2), (-3, 3), (1, 1)]);
    assert_eq!(left.cardinality(&Control), Ok(1));
    assert_eq!(
        left.serialize(&Control).unwrap().as_slice(),
        hex(
            "0108000000020B01008129E1300300000003000000FCFFFFFFFFFFFFFFFDFFFFFFFFFFFFFF0100000000000000020003000100"
        )
    );
    let mut left = read(&foreign(6, &hll, &[(1, i16::MIN), (2, 32760)]));
    let right = read(&foreign(6, &hll, &[(1, -3), (2, 10)]));
    left.merge(&right, &Control).unwrap();
    assert_eq!(entries(&left), [(1, i16::MIN), (2, i16::MAX)]);
    let mut exact = longs(std::iter::repeat_n(7, 32767));
    assert_eq!(entries(&exact), [(SINGLE_HASH, i16::MAX)]);
    exact.add_long(7, &Control).unwrap();
    assert_eq!(
        exact.serialize(&Control).unwrap().as_slice(),
        hex(SATURATED)
    );
}

#[test]
fn setdigest_uses_the_same_hash_bits_for_both_halves_and_clamps_large_overlap() {
    let first = longs(1..=8193);
    let second = longs(4001..=12000);
    assert_eq!(first.hll.cardinality(&Control), Ok(8193));
    assert_eq!(first.jaccard_index(&second, &Control), Ok(0.35825));
    assert_eq!(first.intersection_cardinality(&second, &Control), Ok(4245));
    assert_eq!(second.intersection_cardinality(&first, &Control), Ok(4245));
    let smallest = longs([3136]);
    assert_eq!(first.entries[0].key, -9222985014946384024);
    assert_eq!(first.entries[0], smallest.entries[0]);
    assert_eq!(first.jaccard_index(&smallest, &Control), Ok(1.0));
    assert_eq!(first.intersection_cardinality(&smallest, &Control), Ok(1));
    assert_eq!(smallest.intersection_cardinality(&first, &Control), Ok(1));

    let left = longs([1, 2, 3]);
    let right = longs([2, 3, 4]);
    assert_eq!(left.common_hashes(&right, 3, &Control), Ok(1));
    assert_eq!(left.jaccard_index(&right, &Control), Ok(1.0 / 3.0));
    assert_eq!(left.intersection_cardinality(&right, &Control), Ok(2));
    let empty = longs([]);
    assert!(left.jaccard_index(&empty, &Control).unwrap().is_nan());
    assert!(empty.jaccard_index(&empty, &Control).unwrap().is_nan());
}

#[test]
fn setdigest_different_capacity_regrouping_changes_the_retained_keys() {
    let hll = hex(SINGLE_HLL);
    let a = foreign(3, &hll, &[(1, 1)]);
    let b = foreign(1, &hll, &[(2, 1)]);
    let c = foreign(3, &hll, &[(3, 1)]);
    let mut left = read(&a);
    left.merge_bytes(&b, &Control).unwrap();
    left.merge_bytes(&c, &Control).unwrap();
    let mut right = read(&b);
    right.merge_bytes(&c, &Control).unwrap();
    assert_eq!(right.max_hashes, 1);
    assert_eq!(entries(&right), [(2, 1)]);
    let mut outer = read(&a);
    outer.merge(&right, &Control).unwrap();
    assert_eq!(left.max_hashes, outer.max_hashes);
    assert_eq!(entries(&left), [(1, 1), (2, 1), (3, 1)]);
    assert_eq!(entries(&outer), [(1, 1), (2, 1)]);
}

#[test]
fn setdigest_import_sorts_last_count_wins_and_rejects_noncanonical_partials() {
    let hll = hex(SINGLE_HLL);
    let host = Arc::new(UnaccountedAggregateStateAllocator);
    let mut unordered = foreign(8192, &hll, &[(3, 4), (-4, 1), (3, 7), (-5, -2)]);
    unordered.push(42);
    let restored = read(&unordered);
    assert_eq!(entries(&restored), [(-5, -2), (-4, 1), (3, 7)]);
    assert_eq!(restored.entries.capacity(), 4);
    assert_eq!(
        restored.serialize(&Control).unwrap().as_slice(),
        foreign(8192, &hll, &[(-5, -2), (-4, 1), (3, 7)])
    );
    // The incoming capacity must not determine the allocation size.
    let giant = read(&foreign(i32::MAX, &hll, &[(7, 1)]));
    assert_eq!(giant.entries.capacity(), 1);
    let mut over_capacity = read(&foreign(1, &hll, &[(3, 4), (-4, 1), (5, 7)]));
    assert_eq!(entries(&over_capacity), [(-4, 1), (3, 4), (5, 7)]);
    over_capacity.add_long(7, &Control).unwrap();
    assert_eq!(entries(&over_capacity), [(-4, 1)]);
    let single = PublicSetDigest::from_state_bytes(&hex(SINGLE), host.clone(), &Control).unwrap();
    assert_eq!(
        single.entries.as_slice(),
        &[SetDigestEntry {
            key: SINGLE_HASH,
            count: 1
        }]
    );
    for external in [
        unordered,
        foreign(8192, &hll, &[(2, 1), (1, 1)]),
        foreign(8192, &hll, &[(1, 1), (1, 2)]),
        foreign(8192, &hll, &[(1, 0)]),
        foreign(1, &hll, &[(1, 1)]),
        foreign(8192, &hex("020C01008129E130"), &[(1, 1)]),
        [hex(SINGLE), vec![0xff]].concat(),
    ] {
        drop(read(&external));
        assert!(matches!(
            PublicSetDigest::from_state_bytes(&external, host.clone(), &Control),
            Err(KernelFailure::Internal(_))
        ));
    }
}

#[test]
fn setdigest_prefix_observes_only_the_outer_range_and_returns_a_borrow() {
    let bytes = hex(SINGLE);
    let host = Arc::new(UnaccountedAggregateStateAllocator);
    let (hll, sample) = wire::split_hll(&bytes, "bad version").unwrap();
    assert_eq!(hll, hex(SINGLE_HLL));
    assert_eq!(sample, &bytes[13..]);
    let bad = hex("0101000000FE");
    for prefix in [&bytes[..13], &bad[..]] {
        let hll = setdigest_hll_bytes(prefix, &Control).unwrap();
        assert!(std::ptr::eq(hll, &prefix[5..]));
        assert!(matches!(
            PublicSetDigest::from_state_bytes(prefix, host.clone(), &Control),
            Err(KernelFailure::Internal(_))
        ));
        assert_eq!(
            PublicSetDigest::from_bytes(prefix, host.clone(), &Control)
                .err()
                .unwrap()
                .failure_fact()
                .reason(),
            kernel_reason::INVALID_SETDIGEST
        );
    }
    for length in 0..bytes.len() {
        let value = &bytes[..length];
        assert_eq!(setdigest_hll_bytes(value, &Control).is_ok(), length >= 13);
        assert_eq!(
            PublicSetDigest::from_bytes(value, host.clone(), &Control)
                .err()
                .unwrap()
                .failure_fact()
                .reason(),
            kernel_reason::INVALID_SETDIGEST
        );
        assert!(matches!(
            PublicSetDigest::from_state_bytes(value, host.clone(), &Control),
            Err(KernelFailure::Internal(_))
        ));
    }
    for invalid in [hex("00"), hex("01FFFFFFFF"), hex("01FFFFFF7F")] {
        assert_eq!(
            setdigest_hll_bytes(&invalid, &Control)
                .unwrap_err()
                .failure_fact()
                .reason(),
            kernel_reason::INVALID_SETDIGEST
        );
    }
}

#[test]
fn setdigest_sparse_union_retains_the_first_hll_precision() {
    let mut a = longs([7]);
    let b = read(&foreign(8192, &hex("020C01008038A004"), &[(1, 1)]));
    a.merge(&b, &Control).unwrap();
    assert_eq!(a.hll.bucket_count(), 2048);
    assert_eq!(a.hll.cardinality(&Control), Ok(2));
    assert_eq!(b.hll.bucket_count(), 4096);
}

#[derive(Default)]
struct Tracking {
    live: usize,
    limit: Option<usize>,
    refusal: Option<(usize, usize)>,
}

#[derive(Default)]
struct TrackingHost(Mutex<Tracking>);

impl AggregateStateAllocator for TrackingHost {
    fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
        let mut tracker = self.0.lock().unwrap();
        let peak = tracker.live + layout.size();
        if tracker.limit.is_some_and(|limit| peak > limit) {
            tracker.refusal = Some((tracker.live, layout.size()));
            return Err(KernelFailure::ResourceExhausted);
        }
        let block = UnaccountedAggregateStateAllocator.allocate(layout)?;
        tracker.live = peak;
        Ok(block)
    }

    unsafe fn release(&self, block: NonNull<u8>, layout: Layout) {
        self.0.lock().unwrap().live -= layout.size();
        // SAFETY: this forwards the original allocation and its exact layout.
        unsafe { UnaccountedAggregateStateAllocator.release(block, layout) };
    }
}

#[test]
fn setdigest_hll_promotion_refusal_does_not_publish_new_min_hash() {
    let host = Arc::new(TrackingHost::default());
    let mut value = PublicSetDigest::new(host.clone(), &Control).unwrap();
    for element in 0..251 {
        value.add_long(element, &Control).unwrap();
    }
    let retained = value.retained_bytes();
    assert_eq!(host.0.lock().unwrap().live, retained);
    let old = value.serialize(&Control).unwrap().to_vec();
    host.0.lock().unwrap().limit = Some(retained + 2047);
    assert_eq!(
        value.add_long(251, &Control),
        Err(KernelFailure::ResourceExhausted)
    );
    {
        let mut tracker = host.0.lock().unwrap();
        assert_eq!(tracker.refusal, Some((retained, 2048)));
        assert_eq!(tracker.live, retained);
        tracker.limit = None;
    }
    assert_eq!(value.serialize(&Control).unwrap().as_slice(), old);
    value.add_long(251, &Control).unwrap();
    assert_eq!(value.cardinality(&Control), Ok(252));
    assert_eq!(value.hll.cardinality(&Control), Ok(254));
    assert_eq!(host.0.lock().unwrap().live, value.retained_bytes());
    drop(value);
    assert_eq!(host.0.lock().unwrap().live, 0);
}

struct StopControl {
    calls: AtomicUsize,
    stop: Option<usize>,
}

impl KernelEvaluationControl for StopControl {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        Control.checkpoint(units)?;
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if self.stop == Some(call) {
            Err(KernelFailure::Cancelled)
        } else {
            Ok(())
        }
    }

    fn wait(&self, duration: Duration) -> Result<(), KernelFailure> {
        Control.wait(duration)
    }
}

#[test]
fn setdigest_rolls_back_partial_sample_shift_at_and_below_capacity() {
    let entries: Vec<_> = (0..600).map(|key| (key, 1)).collect();
    for capacity in [599, 600, 601] {
        let bytes = foreign(capacity, &hex(SINGLE_HLL), &entries);
        let mut digest = read(&bytes);
        let stop = StopControl {
            calls: AtomicUsize::new(0),
            // Checkpoint zero, shift one segment, then stop the second.
            stop: Some(2),
        };
        assert_eq!(
            digest.add_hash(u64::MAX, &stop),
            Err(KernelFailure::Cancelled)
        );
        assert_eq!(digest.serialize(&Control).unwrap().as_slice(), bytes);
        digest.add_hash(u64::MAX, &Control).unwrap();
        assert_eq!(digest.entries.len(), capacity as usize);
        assert_eq!(digest.entries[0].key, -1);
        assert_eq!(digest.entries.last().unwrap().key, i64::from(capacity) - 2);
    }
}

#[test]
fn setdigest_merge_cancellation_refunds_staged_parts_without_mutating_input() {
    let host = Arc::new(TrackingHost::default());
    let first = longs(1..=4500).serialize(&Control).unwrap();
    let second = longs(4501..=9000).serialize(&Control).unwrap();
    let mut value = PublicSetDigest::from_bytes(&first, host.clone(), &Control).unwrap();
    let right = read(&second);
    let before = value.retained_bytes();
    let observer = StopControl {
        calls: AtomicUsize::new(0),
        stop: None,
    };
    let expected = value.merged(&right, &observer).unwrap();
    let calls = observer.calls.load(Ordering::SeqCst);
    assert!(calls > 30);
    drop(expected);
    assert_eq!(host.0.lock().unwrap().live, before);
    let stop = StopControl {
        calls: AtomicUsize::new(0),
        stop: Some(calls - 2),
    };
    assert_eq!(value.merge(&right, &stop), Err(KernelFailure::Cancelled));
    assert_eq!(value.serialize(&Control).unwrap().as_slice(), &first[..]);
    assert_eq!(host.0.lock().unwrap().live, before);
    host.0.lock().unwrap().limit = Some(before);
    assert_eq!(
        value.merge(&right, &Control),
        Err(KernelFailure::ResourceExhausted)
    );
    host.0.lock().unwrap().limit = None;
    assert_eq!(value.serialize(&Control).unwrap().as_slice(), &first[..]);
    assert_eq!(host.0.lock().unwrap().live, before);
    value.merge(&right, &Control).unwrap();
    assert_eq!(value.hash_counts().len(), DEFAULT_MAX_HASHES as usize);
    drop(value);
    assert_eq!(host.0.lock().unwrap().live, 0);
}

#[test]
fn setdigest_refuses_foreign_dense_hll_precision_before_publishing_counts() {
    let host = Arc::new(TrackingHost::default());
    let mut left = PublicSetDigest::new(host.clone(), &Control).unwrap();
    for value in 0..252 {
        left.add_long(value, &Control).unwrap();
    }
    let old = left.serialize(&Control).unwrap().to_vec();
    let mut foreign_hll =
        PublicHll::new(4096, Arc::new(UnaccountedAggregateStateAllocator), &Control).unwrap();
    for value in 0..600 {
        foreign_hll.add_bigint(value, &Control).unwrap();
    }
    let foreign_hll = foreign_hll.serialize(&Control).unwrap();
    let input = foreign(8192, &foreign_hll, &[(i64::MIN, 20)]);
    // Both sets are exact despite the incompatible HLLs.
    let right = read(&input);
    assert!(left.is_exact() && right.is_exact());
    assert_eq!(left.intersection_cardinality(&right, &Control), Ok(0));
    let before = left.retained_bytes();
    let failure = left.merge_bytes(&input, &Control).unwrap_err();
    assert_eq!(
        failure.failure_fact().reason(),
        kernel_reason::INVALID_SETDIGEST
    );
    assert!(failure.to_string().contains("different number of buckets"));
    assert_eq!(left.serialize(&Control).unwrap().as_slice(), old);
    assert_eq!(host.0.lock().unwrap().live, before);
    drop(left);
    assert_eq!(host.0.lock().unwrap().live, 0);
}
