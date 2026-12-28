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

fn double() -> FunctionValueType {
    FunctionValueType::new(DataType::Float64, true)
}

fn digest() -> FunctionValueType {
    FunctionValueType::try_with_logical_type(DataType::Binary, true, ValueLogicalType::TDigest)
        .unwrap()
}

fn group(name: &str, types: &[FunctionValueType], distinct: bool) -> PreparedAggregateHandle {
    let PreparedPureKernel::Aggregate(kernel) = prepare(name, types, distinct, false) else {
        panic!("expected a grouped fold")
    };
    assert_eq!(
        kernel.contract().final_type().logical_type(),
        ValueLogicalType::TDigest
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
    clean(&host);
    results
}

fn foreign(point: Option<f64>) -> Vec<u8> {
    let mut bytes = vec![0];
    for x in [
        point.unwrap_or(f64::INFINITY),
        point.unwrap_or(f64::NEG_INFINITY),
        42.0,
        if point.is_some() { 1.0 } else { 0.0 },
    ] {
        bytes.extend(x.to_le_bytes());
    }
    bytes.extend(i32::from(point.is_some()).to_le_bytes());
    if let Some(x) = point {
        bytes.extend(x.to_le_bytes());
        bytes.extend(1.0_f64.to_le_bytes());
    }
    bytes
}

#[test]
fn merge_adopts_the_first_digest_including_its_compression_and_empty_layout() {
    let merge = group("merge", &[digest()], false);
    let stages = merge.local_stages().unwrap();
    for original in [foreign(None), foreign(Some(7.0))] {
        let input: ArrayRef = Arc::new(BinaryArray::from(vec![
            None,
            Some(original.as_slice()),
            None,
        ]));
        let frames = window(
            "merge",
            &[digest()],
            false,
            std::slice::from_ref(&input),
            &[(0, 1), (0, 2), (2, 3)],
        );
        assert_eq!(frames, [None, Some(original.clone()), None]);
        let batches = [vec![input]];
        assert_eq!(run(&merge, &batches).unwrap(), Some(original.clone()));
        let part = run(stages.partial(), &batches).unwrap().unwrap();
        assert_eq!(&part[2..], original.as_slice());
        assert_eq!(
            run(stages.final_stage(), &[vec![binary(&part)]]).unwrap(),
            Some(original)
        );
    }
}

#[test]
fn stages_distinguish_all_signatures_and_reject_corruption_as_internal() {
    let mut tags = std::collections::HashSet::new();
    let mut previous = None;
    let single: ArrayRef = Arc::new(Float64Array::from(vec![3.0, 7.0]));
    let weight: ArrayRef = Arc::new(Float64Array::from(vec![1.5, 1.5]));
    for (name, types, columns) in [
        ("tdigest_agg", vec![double()], vec![single.clone()]),
        (
            "tdigest_agg",
            vec![double(), double()],
            vec![single, weight],
        ),
        ("merge", vec![digest()], vec![binary(&foreign(Some(7.0)))]),
    ] {
        let kernel = group(name, &types, false);
        let stages = kernel.local_stages().unwrap();
        let batches = [columns];
        let part = run(stages.partial(), &batches).unwrap().unwrap();
        assert!(tags.insert(part[0]));
        let direct = run(&kernel, &batches).unwrap();
        let empty = run(stages.partial(), &[]).unwrap().unwrap();
        assert_eq!(empty, [part[0], 0]);
        assert_eq!(
            run(stages.final_stage(), &[vec![binary(&empty)]]).unwrap(),
            None
        );
        assert_eq!(
            run(
                stages.final_stage(),
                &[vec![binary(&empty)], vec![binary(&part)]]
            )
            .unwrap(),
            direct
        );
        let mut corrupt = vec![
            part[..3].to_vec(),
            vec![part[0], 2],
            vec![part[0], 0, 0],
            [part.as_slice(), &[0]].concat(),
        ];
        if let Some(other) = previous.replace(part) {
            corrupt.push(other);
        }
        for bytes in corrupt {
            assert!(matches!(
                run(stages.final_stage(), &[vec![binary(&bytes)]]),
                Err(EvaluationFailure::Kernel(KernelFailure::Internal(_)))
            ));
        }
    }
}

fn total(bytes: &[u8]) -> f64 {
    f64::from_le_bytes(bytes[25..33].try_into().unwrap())
}

#[test]
fn distinct_uses_the_entire_double_tuple_across_batches_and_moving_frames() {
    let types = [double(), double()];
    let values: ArrayRef = Arc::new(Float64Array::from(vec![0.0, -0.0, 0.0, 9.0]));
    let weights: ArrayRef = Arc::new(Float64Array::from(vec![1.5, 1.5, 1.25, 2.25]));
    let kernel = group("tdigest_agg", &types, true);
    assert!(kernel.local_stages().is_none());
    let grouped = run(
        &kernel,
        &[
            vec![values.slice(0, 1), weights.slice(0, 1)],
            vec![values.slice(1, 3), weights.slice(1, 3)],
        ],
    )
    .unwrap()
    .unwrap();
    let frames = window(
        "tdigest_agg",
        &types,
        true,
        &[values, weights],
        &[(0, 1), (0, 2), (0, 4), (2, 4)],
    );
    let totals = frames
        .iter()
        .map(|item| total(item.as_ref().unwrap()))
        .collect::<Vec<_>>();
    assert_eq!(totals, [1.5, 1.5, 5.0, 3.5]);
    for bytes in [&grouped, frames[2].as_ref().unwrap()] {
        assert_eq!(total(bytes), 5.0);
        assert_eq!(i32::from_le_bytes(bytes[33..37].try_into().unwrap()), 3);
        assert_eq!(f64::from_le_bytes(bytes[1..9].try_into().unwrap()), 0.0);
        assert_eq!(f64::from_le_bytes(bytes[9..17].try_into().unwrap()), 9.0);
    }
}
