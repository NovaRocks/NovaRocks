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

#![expect(
    clippy::disallowed_methods,
    reason = "Integration tests own and join their threads and runtime tasks; see ADR-0411."
)]
#![cfg(not(loom))]

//! Install CountingAllocator so ordinary Vec allocations on all threads reach
//! the same counters. The harness allocates too, so compare snapshot deltas
//! with the noise bounds documented below.

use std::alloc::System;
use std::hint::black_box;
use std::sync::{Mutex, MutexGuard};
use std::thread;

use novarocks_memory::observe::allocator::CountingAllocator;
use novarocks_memory::observe::coverage::{
    BlindSpot, CoverageDescriptor, CoverageReport, MeasuredSource, SourceReading,
};

#[global_allocator]
static ALLOCATOR: CountingAllocator<System> = CountingAllocator::new(System);

/// Serialises the tests in this binary.
///
/// The counters are process-wide, so two tests reading them at once would each
/// see the other's allocations. Holding this lock leaves only the harness's
/// own bookkeeping as noise; the blocked test threads are parked and allocate
/// nothing.
static TEST_LOCK: Mutex<()> = Mutex::new(());

/// Bytes of process-wide slack allowed when comparing a live reading against a
/// baseline. Harness bookkeeping is kilobytes; every signal asserted against
/// this tolerance is megabytes.
const HARNESS_NOISE_BYTES: i128 = 1 << 20;

/// Allocation calls of slack allowed on top of the work a test performed:
/// thread spawn bookkeeping and harness output. Asserted against 800 000
/// deliberate allocations, so it still pins the counter to within 0.5%.
const HARNESS_NOISE_ALLOCATIONS: u64 = 4_096;

fn serialise() -> MutexGuard<'static, ()> {
    TEST_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Returns `after - before` as a signed difference, so an assertion can talk
/// about a reading that moved backwards without underflowing.
fn delta(before: u64, after: u64) -> i128 {
    i128::from(after) - i128::from(before)
}

#[test]
fn allocating_raises_live_bytes_and_releasing_returns_to_the_baseline() {
    let _serialised = serialise();
    const SIZE: usize = 8 * 1_024 * 1_024;

    let baseline = ALLOCATOR.snapshot();
    let buffer: Vec<u8> = Vec::with_capacity(SIZE);
    black_box(&buffer);
    let held = ALLOCATOR.snapshot();

    // The cumulative counters are monotonic, so they carry no tolerance: the
    // allocated total must have risen by at least the request.
    let allocated = delta(baseline.allocated_total_bytes, held.allocated_total_bytes);
    assert!(
        allocated >= SIZE as i128,
        "allocated total rose by {allocated}, expected at least {SIZE}: \
         {baseline:?} -> {held:?}"
    );
    assert!(held.allocations > baseline.allocations, "{held:?}");

    // The live reading is a difference of those two totals, so a release by
    // the harness inside the measurement window lowers it. That release is
    // itself counted, which makes the expectation exact rather than
    // approximate: the live rise is the request minus whatever else was freed.
    let released_meanwhile = delta(
        baseline.deallocated_total_bytes,
        held.deallocated_total_bytes,
    );
    let raised = delta(baseline.live_bytes, held.live_bytes);
    assert!(
        raised >= SIZE as i128 - released_meanwhile,
        "live bytes rose by {raised}, expected at least {SIZE} less the \
         {released_meanwhile} bytes freed meanwhile: {baseline:?} -> {held:?}"
    );

    drop(buffer);
    let released = ALLOCATOR.snapshot();
    let residue = delta(baseline.live_bytes, released.live_bytes);
    assert!(
        residue.abs() <= HARNESS_NOISE_BYTES,
        "live bytes did not return to the baseline: off by {residue}: \
         {baseline:?} -> {released:?}"
    );
    assert_eq!(released.failures, baseline.failures, "{released:?}");
}

#[test]
fn concurrent_allocation_returns_to_the_baseline_and_counts_every_request() {
    let _serialised = serialise();
    const THREADS: usize = 8;
    // Keep every thread and the same accounting checks under Miri. The native
    // run retains the full repetition count for the atomic accounting stress.
    const OPERATIONS: usize = if cfg!(miri) { 128 } else { 100_000 };
    const BLOCK: usize = 128;

    let baseline = ALLOCATOR.snapshot();
    let mut workers = Vec::with_capacity(THREADS);
    for _ in 0..THREADS {
        workers.push(thread::spawn(|| {
            for _ in 0..OPERATIONS {
                let block: Vec<u8> = Vec::with_capacity(BLOCK);
                // Escapes the pointer so the allocation cannot be optimised
                // away, which would leave nothing to count.
                black_box(&block);
                drop(block);
            }
        }));
    }
    for worker in workers {
        worker.join().expect("worker thread");
    }
    let after = ALLOCATOR.snapshot();

    let performed = (THREADS * OPERATIONS) as u64;
    let counted = after.allocations - baseline.allocations;
    assert!(
        counted >= performed,
        "counted {counted} allocations, performed at least {performed}"
    );
    assert!(
        counted <= performed + HARNESS_NOISE_ALLOCATIONS,
        "counted {counted} allocations, expected {performed} plus harness noise"
    );
    assert!(
        after.allocated_total_bytes - baseline.allocated_total_bytes >= performed * BLOCK as u64,
        "{baseline:?} -> {after:?}"
    );

    let residue = delta(baseline.live_bytes, after.live_bytes);
    assert!(
        residue.abs() <= HARNESS_NOISE_BYTES,
        "live bytes did not return to the baseline after {performed} paired \
         operations across {THREADS} threads: off by {residue}"
    );
    assert_eq!(after.failures, baseline.failures, "{after:?}");
}

#[test]
fn coverage_lists_the_blind_spots_and_nothing_folds_them_into_a_total() {
    let _serialised = serialise();
    let descriptor = CoverageDescriptor::RUST_GLOBAL_ALLOCATOR;
    assert_eq!(descriptor.source(), MeasuredSource::RustGlobalAllocator);
    assert!(!descriptor.covered_description().is_empty());

    let expected = [
        BlindSpot::DirectSystemAllocation,
        BlindSpot::CustomAllocator,
        BlindSpot::NativeLibrary,
        BlindSpot::DirectMapping,
        BlindSpot::AllocatorRetentionAndFragmentation,
    ];
    assert_eq!(descriptor.blind_spots(), expected.as_slice());
    for spot in descriptor.blind_spots() {
        assert!(!spot.label().is_empty(), "{spot:?}");
        assert!(!spot.description().is_empty(), "{spot:?}");
    }
    assert_eq!(
        BlindSpot::DirectSystemAllocation.measurable_source(),
        None,
        "a bypassed allocator cannot be quantified from inside this process"
    );

    let allocator = ALLOCATOR.snapshot();
    let resident = 64 * 1_024 * 1_024;
    let report = CoverageReport::new(allocator)
        .with_reading(SourceReading::measured(
            MeasuredSource::OperatingSystemResident,
            resident,
        ))
        .with_reading(SourceReading::unknown(MeasuredSource::NativeLibrary));

    assert_eq!(report.readings().len(), 2, "each source keeps its own line");
    assert_eq!(
        report.live_bytes(),
        allocator.live_bytes,
        "an added reading must not change the counted bytes"
    );

    // The only way to a combined figure is for the caller to compute it, which
    // is exactly what no API here offers.
    let hand_rolled_total = report
        .readings()
        .iter()
        .filter_map(|reading| reading.measured_bytes())
        .fold(report.live_bytes(), u64::saturating_add);
    assert_ne!(
        report.live_bytes(),
        hand_rolled_total,
        "the report must not be reporting a folded total already"
    );
    assert_eq!(
        report.readings()[1].measured_bytes(),
        None,
        "an unmeasured source stays unknown instead of contributing zero"
    );
}
