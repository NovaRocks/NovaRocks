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

//! Compact sketches read back from storage, which other engines may have written.

use std::sync::Arc;

use arrow_array::{ArrayRef, BinaryArray};
use arrow_schema::DataType;
use datasketches::theta::ThetaSketchBuilder;
use novarocks_functions::{AggregateInputBatch, TypedAggregateFamily, TypedAggregateKernel};
use novarocks_iceberg_functions::{
    ICEBERG_THETA_MAX_COMPACT_BYTES, IcebergThetaAggregateFamily, estimate_compact_theta,
    union_compact_theta, validate_compact_theta,
};

/// Values 0..1000, stored without ordering their hashes.
const UNORDERED: &[u8] = include_bytes!(
    "../../../../../tests/datasketches-tck/fixtures/theta/java62_quickselect_n1000_unordered_v3.sk"
);
/// Values 100..1100.
const OVERLAPPING: &[u8] = include_bytes!(
    "../../../../../tests/datasketches-tck/fixtures/theta/java62_quickselect_overlap_right_ordered_v3.sk"
);
const CUSTOM_SEED: &[u8] = include_bytes!(
    "../../../../../tests/datasketches-tck/fixtures/theta/java62_quickselect_n1000_custom_seed_ordered_v3.sk"
);

/// A sketch with more nominal entries than NovaRocks uses, so it is larger than
/// anything NovaRocks writes.
fn oversized(distinct: u64) -> Vec<u8> {
    let mut sketch = ThetaSketchBuilder::default().lg_k(14).build().unwrap();
    for value in 0..distinct {
        sketch.update(value);
    }
    let body = sketch.compact(true).serialize();
    assert!(body.len() > ICEBERG_THETA_MAX_COMPACT_BYTES);
    body
}

#[test]
fn another_seed_and_corrupt_bytes_are_rejected() {
    for body in [CUSTOM_SEED, b"corrupt".as_slice(), &[], &UNORDERED[..100]] {
        assert!(validate_compact_theta(body).is_err());
        assert!(estimate_compact_theta(body).is_err());
        assert!(union_compact_theta([body, OVERLAPPING]).is_err());
    }
}

#[test]
fn an_unordered_sketch_merges_exactly() {
    validate_compact_theta(UNORDERED).unwrap();
    assert_eq!(estimate_compact_theta(UNORDERED).unwrap(), 1000.0);
    let merged = union_compact_theta([UNORDERED, OVERLAPPING]).unwrap();
    assert_eq!(estimate_compact_theta(&merged).unwrap(), 1100.0);
}

#[test]
fn an_oversized_sketch_merges_into_a_bounded_one() {
    let body = oversized(60_000);
    validate_compact_theta(&body).unwrap();
    let merged = union_compact_theta([body.as_slice(), UNORDERED]).unwrap();
    assert!(merged.len() <= ICEBERG_THETA_MAX_COMPACT_BYTES);
    // 61,000 distinct values: the Java fixture hashes its longs as this library
    // hashes integers of the same width only for values the two share, so the
    // union lies between 60,000 and 61,000. Three standard errors at 4,096
    // nominal entries are under five percent.
    let estimate = estimate_compact_theta(&merged).unwrap();
    assert!((57_000.0..64_050.0).contains(&estimate), "{estimate}");
}

/// Only NovaRocks writes aggregate states, so those keep the exact form.
#[test]
fn an_aggregate_state_must_still_be_ordered_and_bounded() {
    let family = IcebergThetaAggregateFamily::try_new().unwrap();
    let signature = family.resolve_signature(&[DataType::Int32]).unwrap();
    let kernel = family.prepare(&signature, &Default::default()).unwrap();
    let merge = |body: &[u8]| {
        let input: ArrayRef = Arc::new(BinaryArray::from(vec![body]));
        let batch = AggregateInputBatch::try_new(Some(&input), 1).unwrap();
        let prepared = kernel.prepare_merge(&batch).unwrap();
        let mut state = kernel.create_state().unwrap();
        kernel.merge_row(&mut state, &prepared, 0)
    };
    merge(OVERLAPPING).unwrap();
    assert!(merge(UNORDERED).is_err());
    assert!(merge(&oversized(60_000)).is_err());
}
