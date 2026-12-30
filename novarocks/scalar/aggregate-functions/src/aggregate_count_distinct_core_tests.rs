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

//! Exact exchange bytes of COUNT DISTINCT states. A call only shows the count,
//! so framing, refusals and the independent row count are checked here.

use super::*;
use crate::aggregate_n_largeint_resources::tests::{Control, Host, clean, control};
use novarocks_failure_types::FailureProjection;
use novarocks_functions::DataFailureReason;
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use std::sync::Arc;

fn keys(host: &Arc<Host>) -> DistinctKeys {
    DistinctKeys::new(HostAggregateAllocator::try_new(host.clone()).unwrap())
}

fn observed<T>(
    control: &Control,
    f: impl FnOnce(&mut EvaluationCheckpoints<'_>) -> Result<T, KernelFailure>,
) -> Result<T, KernelFailure> {
    let mut work = EvaluationCheckpoints::new(control);
    let result = f(&mut work);
    work.finish_result(result)
}

fn contents(keys: &DistinctKeys) -> Vec<Vec<u8>> {
    let mut values: Vec<_> = keys.iter().map(<[u8]>::to_vec).collect();
    values.sort_unstable();
    values
}

fn malformed(result: Result<(), KernelFailure>) {
    assert_eq!(
        result.unwrap_err().failure_fact(),
        DataFailureReason::InvalidEncoding.failure_fact()
    );
}

#[test]
fn count_distinct_core_length_prefixed_keys_round_trip_and_tolerate_trailing_bytes() {
    let host = Arc::new(Host::default());
    let control = control(&host, None);
    let mut set = keys(&host);
    let mut merged = keys(&host);
    observed(&control, |work| {
        for key in [&b""[..], b"x", &[7; 5000]] {
            set.insert(key, work)?;
        }
        let mut state = CountWire::Plain.encode(&set, work)?;
        assert_eq!(state.len(), 4 + 3 * 4 + 1 + 5000);
        state.extend_from_slice(b"trailing");
        CountWire::Plain.merge(&mut merged, &state, work)
    })
    .unwrap();
    assert_eq!(contents(&merged), contents(&set));
    assert_eq!(count(&merged).unwrap(), 3);
    drop((set, merged));
    clean(&host);
}

#[test]
fn count_distinct_core_decoder_keeps_empty_duplicate_trailing_keys_and_rejects_truncation() {
    let bytes = [
        3, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, b'x', 1, 0, 0, 0, b'x', 0xff,
    ];
    let host = Arc::new(Host::default());
    let control = control(&host, None);
    let mut merged = keys(&host);
    observed(&control, |work| {
        CountWire::Plain.merge(&mut merged, &bytes, work)
    })
    .unwrap();
    assert_eq!(contents(&merged), [vec![], vec![b'x']]);
    for bytes in [&bytes[..3], &bytes[..7], &bytes[..16]] {
        malformed(observed(&control, |work| {
            CountWire::Plain.merge(&mut keys(&host), bytes, work)
        }));
    }
    drop(merged);
    clean(&host);
}

#[test]
fn variant_distinct_merges_sets_and_independent_occurrences_with_exact_framing() {
    let host = Arc::new(Host::default());
    let control = control(&host, None);
    let state = |values: &[&[u8]], independent| {
        let mut set = keys(&host);
        observed(&control, |work| {
            for key in values {
                set.insert(key, work)?;
            }
            set.add_independent(independent);
            assert_eq!(count(&set)?, values.len() as i64 + independent);
            CountWire::Variant.encode(&set, work)
        })
        .unwrap()
    };
    let first = state(&[b"embedded null", b"one"], 2);
    let second = state(&[b"one"], 1);
    assert_eq!(first[..12], *b"VDC\x81\x02\0\0\0\0\0\0\0");

    let mut merged = keys(&host);
    observed(&control, |work| {
        CountWire::Variant.merge(&mut merged, &first, work)?;
        CountWire::Variant.merge(&mut merged, &second, work)
    })
    .unwrap();
    assert_eq!((merged.len(), count(&merged).unwrap()), (2, 5));

    // Neither encoding reads the other, and this one admits nothing extra.
    let plain = observed(&control, |work| CountWire::Plain.encode(&keys(&host), work)).unwrap();
    let mut trailing = first.clone();
    trailing.push(0);
    let mut negative = first.clone();
    negative[4..12].copy_from_slice(&(-1_i64).to_le_bytes());
    let mut empty_key = first[..12].to_vec();
    empty_key.extend_from_slice(&[1, 0, 0, 0, 0, 0, 0, 0, 9]);
    for (wire, state) in [
        (CountWire::Variant, plain.as_slice()),
        (CountWire::Plain, first.as_slice()),
        (CountWire::Variant, trailing.as_slice()),
        (CountWire::Variant, negative.as_slice()),
        (CountWire::Variant, empty_key.as_slice()),
    ] {
        malformed(observed(&control, |work| {
            wire.merge(&mut keys(&host), state, work)
        }));
    }
    drop((first, second, merged, plain, trailing, negative));
    clean(&host);
}

#[test]
fn variant_distinct_checked_cardinality_includes_the_matchable_set() {
    let host = Arc::new(Host::default());
    let control = control(&host, None);
    let mut state = keys(&host);
    observed(&control, |work| state.insert(b"one", work)).unwrap();
    state.add_independent(i64::MAX - 1);
    assert_eq!(count(&state).unwrap(), i64::MAX);

    let mut second = keys(&host);
    second.add_independent(1);
    let encoded = observed(&control, |work| CountWire::Variant.encode(&second, work)).unwrap();
    let cause = observed(&control, |work| {
        CountWire::Variant.merge(&mut state, &encoded, work)
    })
    .unwrap_err();
    assert_eq!(
        cause.failure_fact(),
        DataFailureReason::NumericOutOfRange.failure_fact()
    );
    drop((state, second, encoded));
    clean(&host);
}
