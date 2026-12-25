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

const TRINO_BIGINT: &str = "007B14AE47E17A843F00000000000000000000000000000000FFFFFFFFFFFFDFFF030000000000200005000000000000000000000040FFFFFFFFFFFFDF7F000000000000000840010000000000008000000000000000F03F0300000000002080D700000000000000000100000000000080FF0000000000000000FFFFFFFFFFFFDF7F";

const TRINO_REAL: &str = "007B14AE47E17A843F00000000000000000000000000000000FFFF07BFFFFFFFFF000014410000000005000000000000000000000040FFFF07BFFFFFFF7F000000000000000840000000000000008000000000000000F03F00001441000000807B00000000000000000000000000000080FF0000000000000000FFFF07BFFFFFFF7F";

const TRINO_DOUBLE: &str = "007B14AE47E17A843F00000000000000000000000000000000FFFFFFFFFFFFE0BF000000000080224005000000000000000000000040FFFFFFFFFFFFE03F000000000000000840FFFFFFFFFFFFFF7FFB0000000000000000FFFFFFFFFFFFE03F00000000000000F03F00000000008022C0FF0000000000000000FFFFFFFFFFFFE03F";

use novarocks_failure_types::{FailureProjection, kernel_reason};
use novarocks_function_types::kernel_failure::INVALID_FUNCTION_ARGUMENT;
use novarocks_functions::{
    AggregateStateAllocator, KernelEvaluationControl, KernelFailure,
    UnaccountedAggregateStateAllocator, public_qdigest::*,
};
use std::sync::Arc;

#[derive(Default)]
struct Host(AtomicUsize);
impl Host {
    fn zero(&self) {
        assert_eq!(self.0.load(Ordering::SeqCst), 0);
    }
}
impl AggregateStateAllocator for Host {
    fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
        let block = UnaccountedAggregateStateAllocator.allocate(layout)?;
        self.0.fetch_add(layout.size(), Ordering::SeqCst);
        Ok(block)
    }
    unsafe fn release(&self, block: NonNull<u8>, layout: Layout) {
        // SAFETY: this block and layout came from the underlying allocator.
        unsafe { UnaccountedAggregateStateAllocator.release(block, layout) }
        self.0.fetch_sub(layout.size(), Ordering::SeqCst);
    }
}
use std::{
    alloc::Layout,
    ptr::NonNull,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

struct Control;
impl KernelEvaluationControl for Control {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        assert!(units <= novarocks_functions::MAX_UNOBSERVED_KERNEL_WORK);
        Ok(())
    }

    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("qdigest never waits")
    }
}

struct TimedControl(Result<i64, KernelFailure>);
impl KernelEvaluationControl for TimedControl {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        Control.checkpoint(units)
    }

    fn wait(&self, duration: Duration) -> Result<(), KernelFailure> {
        Control.wait(duration)
    }

    fn monotonic_host_seconds(&self) -> Result<i64, KernelFailure> {
        self.0.clone()
    }
}

fn hex(value: &str) -> Vec<u8> {
    let (pairs, rest) = value.as_bytes().as_chunks::<2>();
    assert!(rest.is_empty());
    pairs
        .iter()
        .map(|byte| u8::from_str_radix(std::str::from_utf8(byte).unwrap(), 16).unwrap())
        .collect()
}

fn build(
    input: impl IntoIterator<Item = (i64, i64)>,
    accuracy: f64,
    host: Arc<dyn AggregateStateAllocator>,
) -> PublicQDigest {
    let mut digest = None;
    for (value, weight) in input {
        PublicQDigest::update(&mut digest, value, weight, accuracy, host.clone(), &Control)
            .unwrap();
    }
    digest.unwrap()
}

#[test]
fn qdigest_decodes_builds_and_reserializes_fixed_484_three_domain_values() {
    let host = Arc::new(Host::default());
    for (sample, values) in [
        (
            TRINO_BIGINT,
            [-9_007_199_254_740_993, 1, 9_007_199_254_740_995],
        ),
        (TRINO_REAL, [-7.75, 0.0, 9.25].map(real_to_sortable)),
        (TRINO_DOUBLE, [-7.75, -0.0, 9.25].map(double_to_sortable)),
    ] {
        let bytes = hex(sample);
        let read = PublicQDigest::from_bytes(&bytes, host.clone(), &Control).unwrap();
        let update = build(
            values.into_iter().zip([2, 3, 1]),
            DEFAULT_ACCURACY,
            host.clone(),
        );
        for digest in [&read, &update] {
            assert_eq!(digest.max_error(), DEFAULT_ACCURACY);
            assert_eq!(digest.alpha(), 0.0);
            assert_eq!(digest.serialize(&Control).unwrap().as_slice(), bytes);
            assert_eq!(
                digest
                    .values_at([1.0, 0.0, 0.5, 0.0].into_iter(), &Control)
                    .unwrap()
                    .as_slice(),
                [values[2], values[0], values[1], values[0]],
            );
            assert_eq!(
                digest.quantile_at(values[1], &Control).unwrap(),
                Some(2.0 / 6.0)
            );
            assert_eq!(digest.quantile_at(values[0] - 1, &Control).unwrap(), None);
            assert_eq!(digest.quantile_at(values[2] + 1, &Control).unwrap(), None);
            assert!(
                digest
                    .values_at(std::iter::empty(), &Control)
                    .unwrap()
                    .is_empty()
            );
        }
        let mut trailing = bytes.clone();
        trailing.extend_from_slice(&[0xaa, 0xbb]);
        let import = PublicQDigest::from_bytes(&trailing, host.clone(), &Control).unwrap();
        assert_eq!(import.serialize(&Control).unwrap().as_slice(), bytes);
    }
    host.zero();
}

#[test]
fn qdigest_float_order_retains_signed_zero_and_canonicalizes_nan() {
    let real = [
        f32::NEG_INFINITY,
        -7.0,
        -0.0,
        0.0,
        7.0,
        f32::INFINITY,
        f32::NAN,
    ];
    let double = [
        f64::NEG_INFINITY,
        -7.0,
        -0.0,
        0.0,
        7.0,
        f64::INFINITY,
        f64::NAN,
    ];
    let real_order = real.map(real_to_sortable);
    let double_order = double.map(double_to_sortable);
    assert!(real_order.is_sorted_by(|a, b| a < b));
    assert!(double_order.is_sorted_by(|a, b| a < b));
    assert_eq!(
        real_order.map(|bits| real_from_sortable(bits).to_bits()),
        real.map(f32::to_bits)
    );
    assert_eq!(
        double_order.map(|bits| double_from_sortable(bits).to_bits()),
        double.map(f64::to_bits)
    );
    assert_eq!(
        real_to_sortable(f32::from_bits(0xffa0_0001)),
        real_to_sortable(f32::NAN)
    );
    assert_eq!(
        double_to_sortable(f64::from_bits(0xfff4_0000_0000_0001)),
        double_to_sortable(f64::NAN)
    );
}

#[test]
fn qdigest_extrema_and_empty_deserialized_state_do_not_use_float_domain() {
    let host = Arc::new(Host::default());
    let min = i64::MIN;
    let max = i64::MAX;
    let numbers = [min, -9_007_199_254_740_993, 9_007_199_254_740_993, max];
    let digest = build(
        numbers.map(|number| (number, DEFAULT_WEIGHT)),
        DEFAULT_ACCURACY,
        host.clone(),
    );
    assert_eq!(
        digest
            .values_at([0.0, 0.25, 0.5, 0.75, 1.0].into_iter(), &Control)
            .unwrap()
            .as_slice(),
        [min, numbers[1], numbers[2], max, max]
    );
    assert_eq!(digest.quantile_at(max, &Control).unwrap(), Some(0.75));
    assert_eq!(digest.quantile_at(min, &Control).unwrap(), Some(0.0));
    let empty = PublicQDigest::try_new(DEFAULT_ACCURACY, host.clone(), &Control).unwrap();
    let bytes = empty.serialize(&Control).unwrap();
    let empty = PublicQDigest::from_bytes(&bytes, host.clone(), &Control).unwrap();
    assert_eq!(empty.value_at(0.5, &Control).unwrap(), min);
    assert_eq!(empty.quantile_at(0, &Control).unwrap(), None);
    assert!(matches!(
        empty.value_at(2.0, &Control),
        Err(error) if error.failure_fact().reason() == kernel_reason::INVALID_QDIGEST_QUANTILE
    ));
    assert!(matches!(
        empty.value_at(f64::NAN, &Control),
        Err(error) if error.failure_fact().reason() == kernel_reason::INVALID_QDIGEST_QUANTILE
    ));
}

#[test]
fn qdigest_validation_keeps_first_accepted_accuracy_and_separates_build_and_public_merge() {
    let host = Arc::new(Host::default());
    let mut slot = None;
    for (accuracy, error) in [(2.0, "accuracy"), (DEFAULT_ACCURACY, "weight")] {
        let error_result =
            PublicQDigest::update(&mut slot, 1, 0, accuracy, host.clone(), &Control).unwrap_err();
        assert_eq!(
            error_result.failure_fact().reason(),
            INVALID_FUNCTION_ARGUMENT
        );
        assert!(error_result.to_string().contains(error));
    }
    drop(slot.take());
    PublicQDigest::update(&mut slot, 1, 3, DEFAULT_ACCURACY, host.clone(), &Control).unwrap();
    PublicQDigest::update(&mut slot, 2, 1, 0.1, host.clone(), &Control).unwrap();
    assert_eq!(slot.as_ref().unwrap().max_error(), DEFAULT_ACCURACY);
    let differing = build([(5, 5)], 0.1, host.clone())
        .serialize(&Control)
        .unwrap();
    let close = build([(9, 1)], 0.01000001, host.clone())
        .serialize(&Control)
        .unwrap();
    let error =
        PublicQDigest::merge_public(&mut slot, &differing, host.clone(), &Control).unwrap_err();
    assert_eq!(
        error.failure_fact().reason(),
        kernel_reason::INVALID_QDIGEST
    );
    assert!(
        error
            .to_string()
            .contains("different accuracies (0.01 vs. 0.1)")
    );
    PublicQDigest::merge_partial(&mut slot, &differing, host.clone(), &Control).unwrap();
    PublicQDigest::merge_public(&mut slot, &close, host.clone(), &Control).unwrap();
    let resulting = slot.unwrap();
    assert_eq!(resulting.max_error(), DEFAULT_ACCURACY);
    assert_eq!(
        resulting
            .values_at([0.0, 0.5, 1.0].into_iter(), &Control)
            .unwrap()
            .as_slice(),
        [1, 5, 9]
    );
}

#[test]
fn qdigest_preserves_external_decay_and_checks_strict_alpha_after_public_epsilon() {
    let host = Arc::new(Host::default());
    let base = build([(17, 5)], DEFAULT_ACCURACY, host.clone())
        .serialize(&Control)
        .unwrap();
    let decayed = |alpha: f64, landmark: i64| {
        let mut bytes = base.as_slice().to_vec();
        bytes[9..17].copy_from_slice(&alpha.to_le_bytes());
        bytes[17..25].copy_from_slice(&landmark.to_le_bytes());
        bytes
    };
    let first = decayed(0.01, 20);
    let second = decayed(0.01, 80);
    let different = decayed(0.010_000_01, 80);
    let mut slot = Some(PublicQDigest::from_bytes(&first, host.clone(), &Control).unwrap());
    assert_eq!(
        slot.as_ref()
            .unwrap()
            .serialize(&Control)
            .unwrap()
            .as_slice(),
        first
    );
    let error = PublicQDigest::merge_public(&mut slot, &base, host.clone(), &Control).unwrap_err();
    assert!(error.to_string().contains("different alpha values"));
    let error =
        PublicQDigest::merge_public(&mut slot, &different, host.clone(), &Control).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Expected QuantileDigest to have alpha")
    );
    let stopped = TimedControl(Err(KernelFailure::DeadlineExceeded));
    let error =
        PublicQDigest::merge_public(&mut slot, &second, host.clone(), &stopped).unwrap_err();
    assert_eq!(error, KernelFailure::DeadlineExceeded);
    assert_eq!(
        i64::from_le_bytes(
            slot.as_ref().unwrap().serialize(&Control).unwrap()[17..25]
                .try_into()
                .unwrap()
        ),
        20
    );

    let timed = TimedControl(Ok(140));
    PublicQDigest::merge_public(&mut slot, &second, host.clone(), &timed).unwrap();
    let merged = slot.unwrap();
    assert_eq!(merged.alpha(), 0.01);
    assert_eq!(
        i64::from_le_bytes(
            merged.serialize(&Control).unwrap()[17..25]
                .try_into()
                .unwrap()
        ),
        140
    );
    assert_eq!(
        f64::from_le_bytes(
            merged.serialize(&Control).unwrap()[46..54]
                .try_into()
                .unwrap()
        ),
        5.0 / 1.2_f64.exp() + 5.0 / 0.6_f64.exp()
    );
    assert_eq!(merged.quantile_at(17, &timed).unwrap(), Some(0.0));
    assert_eq!(
        merged.quantile_at(17, &TimedControl(Ok(i64::MAX))).unwrap(),
        None
    );
}

#[test]
fn qdigest_inverse_reads_the_histogram_and_final_count_at_their_original_times() {
    struct TickingClock(AtomicUsize);
    impl KernelEvaluationControl for TickingClock {
        fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
            Control.checkpoint(units)
        }
        fn wait(&self, duration: Duration) -> Result<(), KernelFailure> {
            Control.wait(duration)
        }
        fn monotonic_host_seconds(&self) -> Result<i64, KernelFailure> {
            let at = self.0.fetch_add(1, Ordering::Relaxed);
            Ok([140, 140, 141][at])
        }
    }

    let host = Arc::new(Host::default());
    let mut slot = None;
    PublicQDigest::update(&mut slot, 17, 2, 0.01, host.clone(), &Control).unwrap();
    PublicQDigest::update(&mut slot, 19, 3, 0.01, host.clone(), &Control).unwrap();
    let serialized = slot.unwrap().serialize(&Control).unwrap();
    let mut bytes = serialized.as_slice().to_vec();
    bytes[9..17].copy_from_slice(&0.01_f64.to_le_bytes());
    bytes[17..25].copy_from_slice(&80_i64.to_le_bytes());
    let digest = PublicQDigest::from_bytes(&bytes, host, &Control).unwrap();
    let clock = TickingClock(AtomicUsize::new(0));
    let ratio = (2.0 / 0.6_f64.exp()) / (5.0 / 0.61_f64.exp());
    assert_eq!(digest.quantile_at(19, &clock).unwrap(), Some(ratio));
    assert_eq!(clock.0.load(Ordering::Relaxed), 3);
}

#[test]
fn qdigest_rejects_malformed_tree_geometry_before_any_unsafe_walk() {
    let host = Arc::new(Host::default());
    let valid = hex(TRINO_BIGINT);
    let mut wrong_format = valid.clone();
    wrong_format[0] = 1;
    let mut missing_child = valid.clone();
    missing_child[45] = 1;
    let mut invalid_branch = valid.clone();
    invalid_branch[54..62].copy_from_slice(&u64::MAX.to_le_bytes());
    let mut bad_count = valid.clone();
    bad_count[41..45].copy_from_slice(&(-1i32).to_le_bytes());
    for candidate in [
        &[],
        &valid[..44],
        &valid[..valid.len() - 1],
        &wrong_format,
        &missing_child,
        &invalid_branch,
        &bad_count,
    ] {
        assert!(matches!(
            PublicQDigest::from_bytes(candidate, host.clone(), &Control),
            Err(error) if error.failure_fact().reason() == kernel_reason::INVALID_QDIGEST
        ));
        host.zero();
    }
}

struct ProbeHost {
    actual: Host,
    attempts: AtomicUsize,
    refuse_at: AtomicUsize,
}
impl ProbeHost {
    fn new(refuse_at: usize) -> Self {
        Self {
            actual: Host::default(),
            attempts: 0.into(),
            refuse_at: refuse_at.into(),
        }
    }
    fn refuse_next(&self) {
        self.refuse_at
            .store(self.attempts.load(Ordering::SeqCst), Ordering::SeqCst);
    }
}
impl AggregateStateAllocator for ProbeHost {
    fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
        let at = self.attempts.fetch_add(1, Ordering::SeqCst);
        if at == self.refuse_at.load(Ordering::SeqCst) {
            return Err(KernelFailure::DeadlineExceeded);
        }
        self.actual.allocate(layout)
    }
    unsafe fn release(&self, pointer: NonNull<u8>, layout: Layout) {
        // SAFETY: this is the unchanged pointer/layout from the backing host.
        unsafe { self.actual.release(pointer, layout) }
    }
}

struct StopDuringWork;
impl KernelEvaluationControl for StopDuringWork {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        if units == novarocks_functions::MAX_UNOBSERVED_KERNEL_WORK {
            return Err(KernelFailure::Cancelled);
        }
        Ok(())
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("qdigest never waits")
    }
}

#[test]
fn qdigest_tracks_refused_growth_during_update_decode_and_snapshot() {
    let host = Arc::new(ProbeHost::new(usize::MAX));
    let mut slot = Some(build([(1, 1)], DEFAULT_ACCURACY, host.clone()));
    host.refuse_next();
    let error = PublicQDigest::update(&mut slot, 2, 1, DEFAULT_ACCURACY, host.clone(), &Control)
        .unwrap_err();
    assert!(matches!(error, KernelFailure::DeadlineExceeded));
    assert!(slot.is_none());
    host.actual.zero();
    for refuse in [1, 2] {
        let decode_host = Arc::new(ProbeHost::new(refuse));
        assert!(matches!(
            PublicQDigest::from_bytes(&hex(TRINO_REAL), decode_host.clone(), &Control),
            Err(KernelFailure::DeadlineExceeded)
        ));
        decode_host.actual.zero();
    }
    let snapshot_host = Arc::new(ProbeHost::new(usize::MAX));
    let state = build([(1, 1), (2, 1)], DEFAULT_ACCURACY, snapshot_host.clone());
    snapshot_host.refuse_next();
    assert!(matches!(
        state.serialize(&Control),
        Err(KernelFailure::DeadlineExceeded)
    ));
    assert_eq!(state.value_at(1.0, &Control).unwrap(), 2);
    drop(state);
    snapshot_host.actual.zero();
}

#[test]
fn qdigest_cancels_midstream_during_decode_and_copies_without_pending_custody() {
    let owner = Arc::new(Host::default());
    let input = (1..=950).map(|value| (value, 1));
    let state = build(input, 0.0001, owner.clone());
    let bytes = state.serialize(&Control).unwrap();
    let independent = Arc::new(Host::default());
    assert!(matches!(
        PublicQDigest::from_bytes(&bytes, independent.clone(), &StopDuringWork),
        Err(KernelFailure::Cancelled)
    ));
    independent.zero();
    assert!(matches!(
        state.serialize(&StopDuringWork),
        Err(KernelFailure::Cancelled)
    ));
    assert!(matches!(
        state.value_at(1.0, &StopDuringWork),
        Err(KernelFailure::Cancelled)
    ));
    assert!(state.retained_bytes() > std::mem::size_of::<PublicQDigest>());
    drop(bytes);
    drop(state);
    owner.zero();
}

#[test]
fn qdigest_compression_and_public_merge_match_ordered_484_oracles() {
    use sha2::{Digest, Sha256};

    let host = Arc::new(Host::default());
    let rows = |scale| (1..=5000).map(move |i| (((i * 31) % 127 - 63) * scale, i % 9 + 1));
    let small = build(rows(1), 0.2, host.clone());
    let wide = build(rows(9_007_199_254_740_993), 0.2, host.clone());
    let mut merged = None;
    for group in 0..4 {
        let partition = build(
            rows(1)
                .enumerate()
                .filter(|(offset, _)| (offset + 1) % 4 == group)
                .map(|(_, row)| row),
            0.2,
            host.clone(),
        );
        let payload = partition.serialize(&Control).unwrap();
        PublicQDigest::merge_public(&mut merged, &payload, host.clone(), &Control).unwrap();
    }
    let big_scale = 9_007_199_254_740_993;
    let quantiles = [1.0, 0.0, 0.01, 0.1, 0.5, 0.9, 0.99, 0.5];
    for (digest, reference, expected, zero, one) in [
        (
            small,
            "39fa777f516c09086f938f2ec4e5dd480c956c4607009aa34e57ab5704cc75fc",
            [63, -62, -61, -50, 0, 51, 63, 0],
            0.49361872374474897,
            0.5016203240648129,
        ),
        (
            wide,
            "bb928f49f5467f49ef67236eb1e6345ba91e152dc6cd61e84993971da004ca24",
            [63, -63, -62, -51, 0, 51, 62, 0].map(|value| value * big_scale),
            0.496499299859972,
            0.504500900180036,
        ),
        (
            merged.unwrap(),
            "4cd5a5d34d2ab159a9789428b3f9f4bb55e7dfc7ad538d3c613738861a0d21c9",
            [63, -63, -62, -51, 0, 51, 62, 0],
            0.496499299859972,
            0.504500900180036,
        ),
    ] {
        let payload = digest.serialize(&Control).unwrap();
        assert_eq!(Sha256::digest(&payload).as_slice(), hex(reference));
        let consumer = PublicQDigest::from_bytes(&payload, host.clone(), &Control).unwrap();
        assert_eq!(
            consumer
                .values_at(quantiles.into_iter(), &Control)
                .unwrap()
                .as_slice(),
            expected
        );
        assert_eq!(consumer.quantile_at(0, &Control).unwrap(), Some(zero));
        assert_eq!(consumer.quantile_at(1, &Control).unwrap(), Some(one));
    }
    host.zero();
}

#[test]
fn qdigest_external_error_limit_is_not_a_construction_parameter() {
    let mut wire = hex(TRINO_BIGINT);
    wire[1..9].copy_from_slice(&1.0_f64.to_le_bytes());
    let host = Arc::new(Host::default());
    let digest = PublicQDigest::from_bytes(&wire, host.clone(), &Control).unwrap();
    assert_eq!(digest.max_error(), 1.0);
    assert!(PublicQDigest::try_new(1.0, host, &Control).is_err());
}

#[test]
fn qdigest_weighted_rank_survives_partition_and_value_gaps() {
    let host = Arc::new(Host::default());
    let rows = (1..=5000)
        .map(|i| (((i * 31) % 127 - 63) * 1009, i % 9 + 1))
        .collect::<Vec<_>>();
    let mut sorted = rows
        .iter()
        .flat_map(|&(n, w)| std::iter::repeat_n(n, w as usize))
        .collect::<Vec<_>>();
    sorted.sort_unstable();
    for splits in [1, 4, 9] {
        let mut slot = None;
        for part in 0..splits {
            let digest = build(
                rows.iter().copied().skip(part).step_by(splits),
                0.1,
                host.clone(),
            );
            let bytes = digest.serialize(&Control).unwrap();
            PublicQDigest::merge_partial(&mut slot, &bytes, host.clone(), &Control).unwrap();
        }
        let digest = slot.unwrap();
        let slack = sorted.len() / 20;
        for i in 0..=100 {
            let rank = sorted.len() * i / 100;
            let value = digest.value_at(i as f64 / 100.0, &Control).unwrap();
            let low = sorted[rank.saturating_sub(slack)];
            let high = sorted[(rank + slack).min(sorted.len() - 1)];
            assert!(
                (low..=high).contains(&value),
                "splits {splits}, percentile {i}, {low}..={high} does not cover {value}"
            );
        }
    }
    host.zero();
}
