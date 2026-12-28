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

use super::*;
use crate::aggregate_fold_tests::prepare;
use crate::aggregate_n_largeint_resources::tests::{Host, clean, control};
use novarocks_functions::testkit::output_contract::{assert_aggregate, assert_window};
use std::num::NonZeroUsize;

fn digest() -> FunctionValueType {
    FunctionValueType::try_with_logical_type(DataType::Binary, true, ValueLogicalType::SetDigest)
        .unwrap()
}

fn group(name: &str, types: &[FunctionValueType], distinct: bool) -> PreparedAggregateHandle {
    let PreparedPureKernel::Aggregate(kernel) = prepare(name, types, distinct, false) else {
        panic!("expected a grouped fold")
    };
    assert_eq!(
        kernel.contract().final_type().logical_type(),
        ValueLogicalType::SetDigest
    );
    kernel
}

fn binary(bytes: &[u8]) -> ArrayRef {
    Arc::new(BinaryArray::from(vec![bytes]))
}

fn run(
    kernel: &PreparedAggregateHandle,
    batches: &[Vec<ArrayRef>],
) -> Result<Option<Vec<u8>>, EvaluationFailure> {
    let host = Arc::new(Host::default());
    let control = control(&host, None);
    let mut groups =
        AggregateStateColumn::try_new(kernel.clone(), host.clone(), NonZeroUsize::MIN)?;
    groups.push(&control)?;
    let result = (|| {
        for columns in batches {
            let args = columns
                .iter()
                .map(EvaluatedArgument::Column)
                .collect::<Vec<_>>();
            let rows = columns[0].len();
            let selection = Selection::all(rows);
            let mapping = vec![0; rows];
            if kernel.contract().phase().consumes_logical_arguments() {
                let batch = SelectedAggregateUpdateInput::try_new(
                    kernel.contract(),
                    selection,
                    &args,
                    &[],
                    &control,
                )?;
                groups
                    .prepare_update_batch_evaluation(&mapping, batch, &control)?
                    .run(&control)?;
            } else {
                let batch = SelectedAggregateMergeInput::try_new(
                    kernel.contract(),
                    selection,
                    args[0],
                    &control,
                )?;
                groups
                    .prepare_merge_batch_evaluation(&mapping, batch, &control)?
                    .run(&control)?;
            }
            let allocated: usize = host
                .ledger
                .lock()
                .unwrap()
                .blocks
                .iter()
                .map(|(_, layout)| layout.size())
                .sum();
            assert_eq!(
                groups.backing_bytes() + groups.retained_heap_bytes(),
                allocated
            );
        }
        let output = groups
            .emit_evaluation(&[0], 1, &control)
            .inspect(|out| assert_aggregate(kernel.contract(), out))?;
        let values = read::<BinaryArray>(&output)?;
        Ok((!values.is_null(0)).then(|| values.value(0).to_vec()))
    })();
    drop(groups);
    clean(&host);
    result
}

fn window(
    name: &str,
    types: &[FunctionValueType],
    distinct: bool,
    columns: &[ArrayRef],
    ranges: &[(usize, usize)],
) -> Vec<Option<Vec<u8>>> {
    let PreparedPureKernel::Window(kernel) = prepare(name, types, distinct, true) else {
        panic!("expected window")
    };
    let host = Arc::new(Host::default());
    let control = control(&host, None);
    let rows = ranges.len();
    let args = columns
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    let full =
        FullPartitionWindowInput::try_new(kernel.contract(), rows, &args, &[], &control).unwrap();
    let peers = [WindowRowRange {
        start: 0,
        end: rows,
    }];
    let frames = ranges
        .iter()
        .map(|&(start, end)| WindowRowRange { start, end })
        .collect::<Vec<_>>();
    let input = WindowPartitionInput::try_new(full, &peers, &frames, &control).unwrap();
    let mut partition = kernel
        .clone()
        .begin_owned_partition_evaluated(
            input,
            WindowInvocationContext::partition(0, 0),
            host.clone(),
            &control,
        )
        .unwrap();
    let mut results = Vec::new();
    for i in 0..rows {
        let (_, out, _) = partition
            .evaluate(Selection::try_sparse(rows, &[i]).unwrap(), 1, &control)
            .inspect(|out| assert_window(kernel.contract(), out))
            .unwrap()
            .into_parts();
        let bytes = read::<BinaryArray>(&out).unwrap();
        results.push((!bytes.is_null(0)).then(|| bytes.value(0).to_vec()));
    }
    partition.finish(&control).unwrap();
    drop(partition);
    assert_eq!(kernel.finalization(), WindowFinalization::Reusable);
    let streamed = crate::aggregate_window_adapter::stream::tests::stream_snapshots(
        kernel,
        columns,
        ranges,
        host.clone(),
        &control,
    );
    for (out, expected) in streamed.iter().zip(&results) {
        let bytes = read::<BinaryArray>(out).unwrap();
        assert_eq!(
            (!bytes.is_null(0)).then(|| bytes.value(0)),
            expected.as_deref()
        );
    }
    drop(streamed);
    clean(&host);
    results
}

// Trino 484 make_set_digest(7), including the 2048-bucket HLL and one count.
const SEVEN: &[u8] = &[
    1, 8, 0, 0, 0, 2, 11, 1, 0, 0x81, 0x29, 0xe1, 0x30, 0, 32, 0, 0, 1, 0, 0, 0, 0xb2, 0x8f, 0x7f,
    0x25, 0x93, 0x29, 0xe1, 0x30, 1, 0,
];

#[test]
fn setdigest_color_hashes_signed_palette_keys_and_rgb_like_bigint() {
    let color =
        FunctionValueType::try_with_logical_type(DataType::Int32, true, ValueLogicalType::Color)
            .unwrap();
    let kernel = group("make_set_digest", &[color], false);
    let bigint = group(
        "make_set_digest",
        &[FunctionValueType::new(DataType::Int64, true)],
        false,
    );
    let colors: ArrayRef = Arc::new(arrow_array::Int32Array::from(vec![-2, 0xff0000, -2]));
    let longs: ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![-2, 0xff0000, -2]));
    let expected = run(&bigint, &[vec![longs]]).unwrap().unwrap();
    assert_eq!(
        run(&kernel, &[vec![colors.clone()]]).unwrap().unwrap(),
        expected
    );

    let stages = kernel.local_stages().unwrap();
    let mut partials = Vec::new();
    for part in [colors.slice(0, 2), colors.slice(2, 1)] {
        let bytes = run(stages.partial(), &[vec![part]]).unwrap().unwrap();
        partials.push(vec![binary(&bytes)]);
    }
    assert_eq!(
        run(stages.final_stage(), &partials).unwrap().unwrap(),
        expected
    );
}

#[test]
fn only_builder_states_reach_the_final_stage() {
    let kernel = group(
        "make_set_digest",
        &[FunctionValueType::new(DataType::Int64, true)],
        false,
    );
    let stages = kernel.local_stages().unwrap();
    let batch: ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![None, Some(7)]));
    let batches = [vec![batch]];
    assert_eq!(run(&kernel, &batches).unwrap().as_deref(), Some(SEVEN));
    let empty = run(stages.partial(), &[]).unwrap().unwrap();
    assert_eq!(empty, [STATE_TAG, 0]);
    let part = run(stages.partial(), &batches).unwrap().unwrap();
    assert_eq!(&part[..2], &[STATE_TAG, 1]);
    assert_eq!(&part[2..], SEVEN);
    let final_stage = stages.final_stage();
    assert_eq!(run(final_stage, &[vec![binary(&empty)]]).unwrap(), None);
    let twice = run(
        final_stage,
        &[
            vec![binary(&part)],
            vec![binary(&empty)],
            vec![binary(&part)],
        ],
    )
    .unwrap()
    .unwrap();
    let mut expected = SEVEN.to_vec();
    expected[29] = 2;
    assert_eq!(twice, expected);
    let mut foreign = part.clone();
    foreign[15..19].copy_from_slice(&1_i32.to_le_bytes());
    for corrupt in [
        SEVEN.to_vec(),
        vec![STATE_TAG + 1, 0],
        vec![STATE_TAG, 0, 0],
        vec![STATE_TAG, 1],
        [part.as_slice(), &[0]].concat(),
        foreign,
    ] {
        assert!(matches!(
            run(final_stage, &[vec![binary(&corrupt)]]),
            Err(EvaluationFailure::Kernel(KernelFailure::Internal(_)))
        ));
    }
}

#[test]
fn merge_preserves_first_capacity_and_resets_when_the_frame_moves() {
    let kernel = group("merge_set_digest", &[digest()], false);
    assert!(kernel.local_stages().is_none());
    // A present empty sketch, sparse HLL and one-key sample capacity.
    let small = [1, 4, 0, 0, 0, 2, 11, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0];
    let mut expected = SEVEN.to_vec();
    expected[13..17].copy_from_slice(&1_i32.to_le_bytes());
    let column: ArrayRef = Arc::new(BinaryArray::from(vec![
        None,
        Some(small.as_slice()),
        Some(SEVEN),
        None,
    ]));
    assert_eq!(
        run(&kernel, &[vec![column.clone()]]).unwrap(),
        Some(expected.clone())
    );
    let frames = window(
        "merge_set_digest",
        &[digest()],
        false,
        &[column],
        &[(0, 1), (0, 2), (0, 3), (2, 4)],
    );
    assert_eq!(
        frames,
        [
            None,
            Some(small.to_vec()),
            Some(expected),
            Some(SEVEN.to_vec())
        ]
    );
    assert_eq!(
        run(&kernel, &[vec![binary(SEVEN)], vec![binary(&small)]])
            .unwrap()
            .as_deref(),
        Some(SEVEN)
    );
}

#[test]
fn distinct_keeps_the_first_real_bits_across_batches_and_frames() {
    let ty = [FunctionValueType::new(DataType::Float32, true)];
    let kernel = group("make_set_digest", &ty, true);
    assert!(kernel.local_stages().is_none());
    let column: ArrayRef = Arc::new(arrow_array::Float32Array::from(vec![-0.0, 0.0, 0.0]));
    let single = group("make_set_digest", &ty, false);
    let negative = run(&single, &[vec![column.slice(0, 1)]]).unwrap();
    let positive = run(&single, &[vec![column.slice(1, 1)]]).unwrap();
    assert_ne!(negative, positive);
    let result = run(
        &kernel,
        &[vec![column.slice(0, 1)], vec![column.slice(1, 2)]],
    )
    .unwrap();
    assert_eq!(result, negative);
    let frames = window(
        "make_set_digest",
        &ty,
        true,
        &[column],
        &[(0, 1), (0, 2), (1, 3)],
    );
    assert_eq!(frames, [negative.clone(), negative, positive]);
}

#[test]
fn builder_hashes_nominal_slices_without_decoding_them() {
    let payload = b"opaque";
    let bytes = group(
        "make_set_digest",
        &[FunctionValueType::new(DataType::Binary, true)],
        false,
    );
    let input = [vec![binary(payload)]];
    let expected = run(&bytes, &input).unwrap();
    for logical in [
        ValueLogicalType::SetDigest,
        ValueLogicalType::HyperLogLog,
        ValueLogicalType::QDigestBigint,
        ValueLogicalType::QDigestReal,
        ValueLogicalType::QDigestDouble,
    ] {
        let ty = FunctionValueType::try_with_logical_type(DataType::Binary, true, logical).unwrap();
        let kernel = group("make_set_digest", &[ty], false);
        assert_eq!(run(&kernel, &input).unwrap(), expected);
    }
}

#[test]
fn distinct_groups_equal_instants_and_hashes_the_first_zone_key() {
    use novarocks_functions::testkit::TemporalOutputBuilder;
    use novarocks_scalar_types::{
        TemporalMicros, TemporalPrecision, TemporalType, TemporalValue, TimeZoneKey, ValueLayout,
        ValueTypeRef, ValueTypeStorageLifetime,
    };

    let temporal = TemporalType::TimestampWithTimeZone(TemporalPrecision::DEFAULT);
    let ty = FunctionValueType::try_from_value(
        ValueTypeRef::try_new(
            ValueKind::Temporal(temporal),
            true,
            ValueTypeStorageLifetime::pure(),
        )
        .unwrap(),
        ValueLayout::try_new(&temporal.carrier(), ValueTypeStorageLifetime::pure()).unwrap(),
    )
    .unwrap();
    let zone = TimeZoneKey::from_offset_minutes(-420).unwrap();
    let mut values = TemporalOutputBuilder::new(
        novarocks_functions::temporal_cast::Type::Temporal(temporal),
        2,
    )
    .unwrap();
    for key in [zone, TimeZoneKey::UTC] {
        let value = TemporalValue::TimestampWithTimeZone {
            instant: TemporalMicros::new(-1_000, 0).unwrap(),
            zone: key,
        };
        values.temporal(temporal, value).unwrap();
    }
    let result = run(
        &group("make_set_digest", &[ty], true),
        &[vec![values.finish()]],
    )
    .unwrap();
    let bigint = group(
        "make_set_digest",
        &[FunctionValueType::new(DataType::Int64, true)],
        false,
    );
    let packed = (-1_i64 << 12) | i64::from(zone.raw());
    let column: ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![packed]));
    assert_eq!(result, run(&bigint, &[vec![column]]).unwrap());
}
