// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Inspect the internal double pairs before MAP collision handling, the
//! buffer occupancy, partial boundaries and allocator settlement.

use super::*;
use crate::aggregate_n_largeint_resources::tests::{Host, clean, control};
use novarocks_failure_types::FailureProjection;
use novarocks_function_types::kernel_failure::INVALID_FUNCTION_ARGUMENT;
use std::sync::Arc;

fn run(f: impl FnOnce(&HostAggregateAllocator, &dyn KernelEvaluationControl, &Arc<Host>)) {
    let host = Arc::new(Host::default());
    {
        let allocator = HostAggregateAllocator::try_new(host.clone()).unwrap();
        f(&allocator, &control(&host, None), &host);
    }
    clean(&host);
}

fn histogram(
    allocator: &HostAggregateAllocator,
    control: &dyn KernelEvaluationControl,
    limit: i64,
    inputs: &[Bucket],
) -> Histogram {
    let mut h = Histogram::new(limit, allocator).unwrap();
    for &(value, weight) in inputs {
        h.add(value, weight, control).unwrap();
    }
    h
}

#[test]
fn the_first_valid_row_checks_both_signed_integer_boundaries_without_allocating() {
    run(|a, _, host| {
        let before = host.ledger.lock().unwrap().typed_attempts;
        for limit in [i64::MIN, -1, 0, 1] {
            let failure = Histogram::new(limit, a).err().unwrap();
            assert_eq!(failure.failure_fact().reason(), INVALID_FUNCTION_ARGUMENT);
        }
        Histogram::new(MAX_BUCKETS as i64, a).unwrap();
        for limit in [MAX_BUCKETS as i64 + 1, i32::MAX as i64, i32::MAX as i64 + 1] {
            assert!(matches!(
                Histogram::new(limit, a),
                Err(KernelFailure::Internal(_))
            ));
        }
        assert_eq!(host.ledger.lock().unwrap().typed_attempts, before);
    });
}

#[test]
fn ties_use_the_left_id_and_only_mutable_compaction_changes_the_next_frame() {
    run(|a, c, _| {
        let mut h = histogram(a, c, 2, &[(0., 1.), (2., 1.), (4., 1.)]);
        let mut grouped = histogram(a, c, 2, &[(0., 1.), (2., 1.), (4., 1.)]);
        let third = h.compact(c).unwrap();
        assert_eq!(third, grouped.snapshot(c).unwrap());
        grouped.add(3., 1., c).unwrap();
        h.add(3., 1., c).unwrap();
        assert_eq!(
            grouped.snapshot(c).unwrap().as_slice(),
            &[(0., 1.), (3., 3.)]
        );
        assert_eq!(h.compact(c).unwrap().as_slice(), &[(1., 2.), (3.5, 2.)]);
        assert_eq!(third.as_slice(), &[(1., 2.), (4., 1.)]);
    });
}

#[test]
fn duplicate_centers_survive_a_partial_and_change_the_repeated_frame() {
    run(|a, c, _| {
        let mut h = histogram(a, c, 2, &[(0., -1.), (1., 2.), (2., 4.)]);
        let bytes = h.serialize(c).unwrap();
        let mut slot = None;
        Histogram::merge(&mut slot, &bytes, a, c).unwrap();
        let mut merged = slot.unwrap();
        assert_eq!(h.compact(c).unwrap().as_slice(), &[(2., 1.), (2., 4.)]);
        assert_eq!(merged.entries, h.entries);
        assert_eq!(h.compact(c).unwrap().as_slice(), &[(2., 5.)]);
        assert_eq!(merged.compact(c).unwrap(), h.entries);
    });
}

#[test]
fn update_waits_until_the_row_after_the_buffer_fills() {
    run(|a, c, host| {
        let mut h = Histogram::new(2, a).unwrap();
        for index in 0..102 {
            h.add((index % 3) as f64 * 2., 1., c).unwrap();
        }
        assert_eq!(h.entries.len(), 102);
        h.add(3., 34., c).unwrap();
        assert_eq!(h.entries.as_slice(), &[(1., 68.), (4., 34.), (3., 34.)]);
        assert_eq!(h.snapshot(c).unwrap().as_slice(), &[(1., 68.), (3.5, 68.)]);
        let live: usize = host
            .ledger
            .lock()
            .unwrap()
            .blocks
            .iter()
            .map(|(_, l)| l.size())
            .sum();
        assert_eq!(live, h.retained_bytes());
    });
}

#[test]
fn partial_merge_uses_the_first_limit_and_checks_structure_before_allocating() {
    run(|a, c, host| {
        let first = histogram(a, c, 2, &[(0., 0.5), (0., 0.5), (2., 1.)])
            .serialize(c)
            .unwrap();
        let other = histogram(a, c, 4, &[(4., 1.), (4., 0.)])
            .serialize(c)
            .unwrap();
        let mut slot = None;
        Histogram::merge(&mut slot, &first, a, c).unwrap();
        Histogram::merge(&mut slot, &other, a, c).unwrap();
        let before = host.ledger.lock().unwrap().typed_attempts;
        for invalid in [
            &first[..7],
            &other[..8],
            &first[..first.len() - 1],
            &[0; 8],
            &[255; 8],
        ] {
            assert!(matches!(
                Histogram::merge(&mut slot, invalid, a, c),
                Err(KernelFailure::Internal(_))
            ));
        }
        assert_eq!(host.ledger.lock().unwrap().typed_attempts, before);
        let merged = slot.unwrap();
        assert_eq!(merged.limit, 2);
        assert_eq!(merged.entries.as_slice(), &[(1., 2.), (4., 1.)]);
    });
}

#[test]
fn floating_point_keys_sort_as_java_doubles_and_group_by_numeric_equality() {
    run(|a, c, _| {
        let mut h = histogram(
            a,
            c,
            4,
            &[
                (-f64::NAN, 7.),
                (0., 0.),
                (f64::INFINITY, 3.),
                (-0., -2.),
                (f64::NAN, 1.),
            ],
        );
        let values = h.compact(c).unwrap();
        assert_eq!(values.len(), 4);
        assert_eq!(values[0].0.to_bits(), (-0.0f64).to_bits());
        assert_eq!(values[0].1, -2.);
        assert_eq!(values[1], (f64::INFINITY, 3.));
        assert!(values[2].0.is_nan() && values[3].0.is_nan());
        assert_eq!((values[2].1, values[3].1), (7., 1.));
        let zeros = histogram(a, c, 2, &[(0., 0.), (1., 0.), (2., 0.)]);
        assert!(matches!(zeros.snapshot(c), Err(KernelFailure::Internal(_))));
    });
}

#[test]
fn repeated_neighbor_replacements_preserve_every_input_weight() {
    run(|a, c, _| {
        let mut h = Histogram::new(47, a).unwrap();
        for i in 0..1500 {
            h.add(((i * 127) % 701) as f64, 0.5, c).unwrap();
        }
        let buckets = h.compact(c).unwrap();
        assert_eq!(buckets.len(), 47);
        assert!(buckets.windows(2).all(|pair| pair[0].0 < pair[1].0));
        assert!(buckets.iter().all(|(x, _)| (0.0..=700.0).contains(x)));
        assert_eq!(buckets.iter().map(|entry| entry.1).sum::<f64>(), 750.);
    });
}

#[test]
fn every_compaction_allocation_and_mid_sort_cancellation_release_scratch() {
    // Snapshot, links, candidate queue, then the surviving entries.
    for offset in 0..4 {
        run(|a, c, host| {
            let h = histogram(a, c, 2, &[(0., 1.), (2., 1.), (4., 1.)]);
            let at = host.ledger.lock().unwrap().typed_attempts + offset;
            *host.armed_typed.lock().unwrap() = Some((at, KernelFailure::ResourceExhausted));
            assert!(matches!(
                h.snapshot(c),
                Err(KernelFailure::ResourceExhausted)
            ));
        });
    }
    run(|a, c, host| {
        let mut h = Histogram::new(500, a).unwrap();
        for i in (0..600).rev() {
            h.add(i as f64, 1., c).unwrap();
        }
        let cancelled = control(host, Some((3, KernelFailure::Cancelled)));
        assert!(matches!(
            h.snapshot(&cancelled),
            Err(KernelFailure::Cancelled)
        ));
        assert_eq!(h.entries.len(), 600);
    });
}
