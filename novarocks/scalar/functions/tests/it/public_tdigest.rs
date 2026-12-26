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

use novarocks_failure_types::{FailureClass, FailureProjection, kernel_reason};
use novarocks_function_types::kernel_failure::INVALID_FUNCTION_ARGUMENT;
use novarocks_functions::{
    AggregateStateAllocator, KernelEvaluationControl, KernelFailure,
    UnaccountedAggregateStateAllocator, public_tdigest::PublicTDigest,
};
use std::{
    alloc::Layout,
    ptr::NonNull,
    sync::{Arc, Mutex},
    time::Duration,
};

const SINGLE: &str = "000000000000001C400000000000001C400000000000005940000000000000F03F010000000000000000001C40000000000000F03F";
const WEIGHTED: &str = "0000000000000008400000000000001C400000000000005940000000000000144003000000000000000000084000000000000010400000000000001C40000000000000F83F000000000000F03F0000000000000440";
const EMPTY: &str = "00000000000000F07F000000000000F0FF0000000000005940000000000000000000000000";

struct Running;
impl KernelEvaluationControl for Running {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        assert!(units <= novarocks_functions::MAX_UNOBSERVED_KERNEL_WORK);
        Ok(())
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("TDigest does not wait");
    }
}

#[derive(Debug)]
struct Budget {
    live: usize,
    limit: usize,
    peak: usize,
}

struct Host(Mutex<Budget>);
impl Host {
    fn new() -> Arc<Self> {
        Arc::new(Self(Mutex::new(Budget {
            live: 0,
            limit: usize::MAX,
            peak: 0,
        })))
    }
    fn live(&self) -> usize {
        self.0.lock().unwrap().live
    }
}

impl AggregateStateAllocator for Host {
    fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
        let mut budget = self.0.lock().unwrap();
        let target = budget
            .live
            .checked_add(layout.size())
            .ok_or(KernelFailure::ResourceExhausted)?;
        if target > budget.limit {
            return Err(KernelFailure::ResourceExhausted);
        }
        let block = UnaccountedAggregateStateAllocator.allocate(layout)?;
        budget.live = target;
        budget.peak = budget.peak.max(target);
        Ok(block)
    }
    unsafe fn release(&self, pointer: NonNull<u8>, layout: Layout) {
        // SAFETY: the matching allocation used this exact block and layout.
        unsafe { UnaccountedAggregateStateAllocator.release(pointer, layout) };
        self.0.lock().unwrap().live -= layout.size();
    }
}

fn bytes(hex: &str) -> Vec<u8> {
    hex::decode(hex.trim()).unwrap()
}

#[test]
fn public_tdigest_airlift_bytes_round_trip_and_retain_explicit_weight() {
    let host = Host::new();
    let single = bytes(SINGLE);
    let weighted = bytes(WEIGHTED);
    let mut builder = PublicTDigest::try_new(host.clone(), &Running).unwrap();
    builder.update(7.0, 1.0, &Running).unwrap();
    assert_eq!(builder.serialize(&Running).unwrap().as_slice(), single);
    assert_eq!(builder.value_at(0.5, &Running).unwrap(), 7.0);
    let mut builder = PublicTDigest::try_new(host.clone(), &Running).unwrap();
    for (value, weight) in [(3.0, 1.5), (7.0, 2.5), (4.0, 1.0)] {
        builder.update(value, weight, &Running).unwrap();
    }
    assert_eq!(builder.serialize(&Running).unwrap().as_slice(), weighted);
    let mut extra = weighted.clone();
    extra.extend([0xaa, 0xbb]);
    assert_eq!(
        PublicTDigest::canonical_bytes(&extra, &Running).unwrap(),
        weighted
    );
    let value = PublicTDigest::from_bytes(&extra, host.clone(), &Running).unwrap();
    assert_eq!(value.serialize(&Running).unwrap().as_slice(), weighted);
    assert_eq!(
        value
            .values_at(&[0.0, 0.5, 1.0], &Running)
            .unwrap()
            .as_slice(),
        &[3.0, 4.0, 7.0]
    );
    assert_eq!(
        value
            .values_at(&[0.0, 0.0, 0.5, 0.5, 1.0], &Running)
            .unwrap()
            .as_slice(),
        &[3.0, 3.0, 4.0, 4.0, 7.0]
    );
    assert!(value.values_at(&[], &Running).unwrap().is_empty());
}

#[test]
fn public_tdigest_published_values_and_queries_do_not_mutate_live_state() {
    let host = Host::new();
    let initial = bytes(WEIGHTED);
    let mut value = PublicTDigest::from_bytes(&initial, host.clone(), &Running).unwrap();
    let first = value.serialize(&Running).unwrap();
    assert_eq!(value.value_at(1.0, &Running).unwrap(), 7.0);
    value.update(-5.0, 1.0, &Running).unwrap();
    value.merge_bytes(&bytes(SINGLE), &Running).unwrap();
    let second = value.serialize(&Running).unwrap();
    assert_eq!(first.as_slice(), initial);
    assert_ne!(first.as_slice(), second.as_slice());
    let second = PublicTDigest::from_bytes(&second, host.clone(), &Running).unwrap();
    assert_eq!(
        second.values_at(&[0.0, 1.0], &Running).unwrap().as_slice(),
        &[-5.0, 7.0]
    );
    assert_eq!(
        second.serialize(&Running).unwrap()[25..33],
        7.0f64.to_le_bytes()
    );
}

#[test]
fn public_tdigest_wire_checks_version_header_and_count_before_allocation() {
    let host = Host::new();
    let single = bytes(SINGLE);
    let empty = bytes(EMPTY);
    let mut wrong_version = single.clone();
    wrong_version[0] = 1;
    let mut negative_count = single.clone();
    negative_count[33..37].copy_from_slice(&(-1i32).to_le_bytes());
    let mut huge_count = single.clone();
    huge_count[33..37].copy_from_slice(&i32::MAX.to_le_bytes());
    let mut low_compression = single.clone();
    low_compression[17..25].copy_from_slice(&9f64.to_le_bytes());
    for invalid in [
        b"",
        &single[..25],
        &single[..single.len() - 1],
        &wrong_version,
        &negative_count,
        &huge_count,
        &low_compression,
    ] {
        let error = PublicTDigest::canonical_bytes(invalid, &Running).unwrap_err();
        assert_eq!(error.failure_fact().class(), FailureClass::Data);
        assert_eq!(
            error.failure_fact().reason(),
            kernel_reason::INVALID_TDIGEST
        );
        let error = PublicTDigest::from_bytes(invalid, host.clone(), &Running)
            .err()
            .expect("malformed public value");
        assert_eq!(
            error.failure_fact().reason(),
            kernel_reason::INVALID_TDIGEST
        );
        assert_eq!(host.0.lock().unwrap().peak, 0);
        assert_eq!(host.live(), 0);
    }
    let empty = PublicTDigest::from_bytes(&empty, host.clone(), &Running).unwrap();
    assert!(empty.value_at(0.0, &Running).unwrap().is_nan());
    assert_eq!(empty.serialize(&Running).unwrap().as_slice(), bytes(EMPTY));
}

fn from_centroids(
    min: f64,
    max: f64,
    compression: f64,
    total: f64,
    means: &[f64],
    weights: &[f64],
) -> Vec<u8> {
    let mut bytes = vec![0];
    for number in [min, max, compression, total] {
        bytes.extend(number.to_le_bytes());
    }
    bytes.extend((means.len() as i32).to_le_bytes());
    for number in means.iter().chain(weights) {
        bytes.extend(number.to_le_bytes());
    }
    bytes
}

#[test]
fn public_tdigest_matches_airlift_weighted_tails_and_double_order() {
    let host = Host::new();
    let encoded = from_centroids(0.0, 10.0, 50.0, 10.0, &[2.0, 8.0], &[5.0, 5.0]);
    let value = PublicTDigest::from_bytes(&encoded, host.clone(), &Running).unwrap();
    assert_eq!(value.serialize(&Running).unwrap().as_slice(), encoded);
    let quantiles = [0., 0.1, 0.15, 0.25, 0.35, 0.5, 0.65, 0.75, 0.85, 0.9, 1.];
    let expected = [
        0.,
        0.,
        0.6666666666666666,
        2.,
        3.2,
        5.,
        6.800000000000001,
        8.,
        9.333333333333334,
        10.,
        10.,
    ];
    assert_eq!(
        value.values_at(&quantiles, &Running).unwrap().as_slice(),
        &expected
    );
    for (&quantile, result) in quantiles.iter().zip(expected) {
        assert_eq!(
            value.value_at(quantile, &Running).unwrap(),
            result,
            "q={quantile}"
        );
    }
    assert!(value.value_at(f64::NAN, &Running).unwrap().is_nan());
    assert!(value.values_at(&[0.0, f64::NAN], &Running).unwrap()[1].is_nan());
    for quantiles in [[1.0, 0.0], [0.0, -0.0], [f64::NAN, 0.0], [2.0, 0.0]] {
        assert_eq!(
            value
                .values_at(&quantiles, &Running)
                .unwrap_err()
                .failure_fact()
                .reason(),
            INVALID_FUNCTION_ARGUMENT
        );
    }
    for invalid in [2.0, -0.5, f64::INFINITY] {
        for error in [
            value.value_at(invalid, &Running).unwrap_err(),
            value.values_at(&[invalid], &Running).unwrap_err(),
        ] {
            assert_eq!(error.failure_fact().class(), FailureClass::Data);
            assert_eq!(
                error.failure_fact().reason(),
                kernel_reason::INVALID_TDIGEST_QUANTILE
            );
        }
    }
}

#[test]
fn public_tdigest_reproduces_weight_error_priority_and_total_overflow() {
    let host = Host::new();
    let mut value = PublicTDigest::try_new(host.clone(), &Running).unwrap();
    for weight in [0.5, f64::INFINITY, f64::NAN] {
        let cause = value.update(f64::NAN, weight, &Running).unwrap_err();
        assert_eq!(cause.failure_fact().reason(), INVALID_FUNCTION_ARGUMENT);
        assert!(cause.to_string().starts_with("weight must"));
    }
    for sample in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let error = value.update(sample, 1.0, &Running).unwrap_err();
        assert_eq!(error.failure_fact().class(), FailureClass::Data);
        assert_eq!(
            error.failure_fact().reason(),
            kernel_reason::INVALID_TDIGEST_SAMPLE
        );
    }
    value.update(1.0, 1e308, &Running).unwrap();
    value.update(2.0, 1e308, &Running).unwrap();
    assert_eq!(value.value_at(0.5, &Running).unwrap(), 2.0);
    assert_eq!(
        value.serialize(&Running).unwrap().as_slice(),
        from_centroids(1.0, 2.0, 100.0, f64::INFINITY, &[1.0, 2.0], &[1e308, 1e308])
    );
}

struct StopDuringCompaction(Mutex<u32>);
impl KernelEvaluationControl for StopDuringCompaction {
    fn checkpoint(&self, steps: u32) -> Result<(), KernelFailure> {
        let mut pending = self.0.lock().unwrap();
        *pending = pending
            .checked_sub(steps)
            .ok_or(KernelFailure::DeadlineExceeded)?;
        Ok(())
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("TDigest does not wait");
    }
}

#[test]
fn public_tdigest_compaction_accounts_live_peak_and_cancelled_snapshot_refunds() {
    let host = Host::new();
    let mut value = PublicTDigest::try_new(host.clone(), &Running).unwrap();
    // Airlift grows to 6 * (2 * compression + 10) before compacting.
    let capacity = 6 * (2 * 100 + 10);
    for sample in 0..capacity {
        value.update((sample % 271) as f64, 1.0, &Running).unwrap();
    }
    let stock = host.live();
    assert_eq!(value.retained_bytes(), stock);
    host.0.lock().unwrap().limit = stock + capacity * size_of::<[f64; 2]>() - 1;
    assert_eq!(
        value.update(7.0, 1.0, &Running),
        Err(KernelFailure::ResourceExhausted)
    );
    assert_eq!(stock, host.live());
    host.0.lock().unwrap().limit = usize::MAX;
    let before = value.serialize(&Running).unwrap().as_slice().to_vec();
    let control = StopDuringCompaction(Mutex::new(1000));
    assert!(matches!(
        value.serialize(&control),
        Err(KernelFailure::DeadlineExceeded)
    ));
    assert_eq!(stock, host.live());
    assert_eq!(value.serialize(&Running).unwrap().as_slice(), &before);
    value.update(7.0, 1.0, &Running).unwrap();
    assert!(host.0.lock().unwrap().peak >= stock + capacity * size_of::<[f64; 2]>());
    assert_eq!(value.retained_bytes(), host.live());
    drop(value);
    assert_eq!(host.live(), 0);
}

fn build_samples(host: &Arc<Host>, input: std::ops::Range<usize>) -> PublicTDigest {
    let mut digest = PublicTDigest::try_new(host.clone(), &Running).unwrap();
    for ordinal in input {
        let value = (ordinal * 17 % 203) as f64 / 4.0;
        let weight = 1.0 + (ordinal % 3) as f64 * 0.25;
        digest.update(value, weight, &Running).unwrap();
    }
    digest
}

#[test]
fn public_tdigest_writer_matches_trino_weighted_ties_after_multiple_compactions() {
    let host = Host::new();
    for (count, expected) in [
        (
            1000,
            include_str!("../../src/aggregate_values/public_tdigest/fixtures/produce_1000.hex"),
        ),
        (
            3500,
            include_str!("../../src/aggregate_values/public_tdigest/fixtures/produce_3500.hex"),
        ),
    ] {
        let value = build_samples(&host, 0..count);
        let expected = bytes(expected);
        let actual = value.serialize(&Running).unwrap();
        assert_eq!(
            actual.as_slice(),
            expected,
            "ordered single input of {count} weighted rows"
        );
    }
}

#[test]
fn public_tdigest_merges_trino_partial_bytes_and_matches_reference_queries() {
    let host = Host::new();
    let first = build_samples(&host, 0..250).serialize(&Running).unwrap();
    let mut final_state = PublicTDigest::from_bytes(&first, host.clone(), &Running).unwrap();
    for range in [250..500, 500..750] {
        let state_bytes = build_samples(&host, range).serialize(&Running).unwrap();
        final_state.merge_bytes(&state_bytes, &Running).unwrap();
    }
    let expected = bytes(include_str!(
        "../../src/aggregate_values/public_tdigest/fixtures/merged_exported_partials.hex"
    ));
    let actual = final_state.serialize(&Running).unwrap();
    assert_eq!(actual.as_slice(), expected);
    let quantiles = [0.0, 0.001, 0.2, 0.5, 0.98, 1.0];
    let reloaded = PublicTDigest::from_bytes(&actual, host.clone(), &Running).unwrap();
    let result = reloaded.values_at(&quantiles, &Running).unwrap();
    assert_eq!(
        result.as_slice(),
        &[
            0.0,
            0.0,
            9.945521112301538,
            25.102721619528715,
            49.38842592592592,
            50.5
        ]
    );

    // Trino's grouped physical plan produces a different valid set of centroids
    // from the explicit public export, import and merge order exercised above.
    let grouped = bytes(include_str!(
        "../../src/aggregate_values/public_tdigest/fixtures/partitioned.hex"
    ));
    let grouped = PublicTDigest::from_bytes(&grouped, host.clone(), &Running).unwrap();
    let result = grouped.values_at(&quantiles, &Running).unwrap();
    assert_eq!(
        result.as_slice(),
        &[
            0.0,
            0.0,
            10.010593432485452,
            25.031587434346246,
            49.37569921179761,
            50.5
        ]
    );
}

#[test]
fn public_tdigest_shares_the_cursor_within_each_array_only() {
    let host = Host::new();
    let mut digest = PublicTDigest::try_new(host.clone(), &Running).unwrap();
    for x in [3.0, 7.0] {
        digest.update(x, 1.5, &Running).unwrap();
    }
    let bytes = digest.serialize(&Running).unwrap();
    let decoded = PublicTDigest::from_bytes(&bytes, host.clone(), &Running).unwrap();
    for value in [&digest, &decoded] {
        assert_eq!(value.value_at(0.6875, &Running).unwrap(), 7.0);
        let pair = [Ok(0.5), Ok(0.6875)].into_iter();
        assert_eq!(
            value.values_at_iter(pair, &Running).unwrap().as_slice(),
            &[5.0, 6.5]
        );
        assert_eq!(
            value.values_at(&[0.6875], &Running).unwrap().as_slice(),
            &[7.0]
        );
    }
}

#[test]
fn public_tdigest_external_compression_survives_empty_and_singleton_reads() {
    let host = Host::new();
    for (sample, expected) in [
        (
            from_centroids(f64::INFINITY, f64::NEG_INFINITY, 42.0, 0.0, &[], &[]),
            None,
        ),
        (
            from_centroids(7.0, 7.0, 42.0, 1.0, &[7.0], &[1.0]),
            Some(7.0),
        ),
    ] {
        let mut digest = PublicTDigest::from_bytes(&sample, host.clone(), &Running).unwrap();
        assert_eq!(digest.serialize(&Running).unwrap().as_slice(), sample);
        let q = digest.value_at(0.5, &Running).unwrap();
        if let Some(x) = expected {
            assert_eq!(q, x);
            assert_eq!(digest.value_at(f64::NAN, &Running).unwrap(), x);
            assert_eq!(
                digest
                    .values_at(&[-0.0, 0.0, f64::NAN, f64::NAN], &Running)
                    .unwrap()
                    .as_slice(),
                &[x; 4]
            );
        } else {
            assert!(q.is_nan());
        }
        digest.merge_bytes(&bytes(SINGLE), &Running).unwrap();
        assert_eq!(
            digest.serialize(&Running).unwrap()[17..25],
            42.0f64.to_le_bytes()
        );
        assert_eq!(digest.value_at(0.5, &Running).unwrap(), 7.0);
    }
    assert_eq!(host.live(), 0);
}

#[test]
fn public_tdigest_quantile_buffer_returns_original_failure_and_releases_memory() {
    let host = Host::new();
    let digest = PublicTDigest::from_bytes(&bytes(SINGLE), host.clone(), &Running).unwrap();
    let stock = host.live();
    let interrupted = [Ok(0.5), Err(KernelFailure::Cancelled)].into_iter();
    assert_eq!(
        digest.values_at_iter(interrupted, &Running).unwrap_err(),
        KernelFailure::Cancelled
    );
    assert_eq!(host.live(), stock);
    host.0.lock().unwrap().limit = stock;
    assert_eq!(
        digest.values_at(&[0.0, 1.0], &Running).unwrap_err(),
        KernelFailure::ResourceExhausted
    );
    assert_eq!(host.live(), stock);
    drop(digest);
    assert_eq!(host.live(), 0);
}
