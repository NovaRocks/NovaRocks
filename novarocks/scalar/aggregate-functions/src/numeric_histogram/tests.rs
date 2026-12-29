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

use arrow_array::MapArray;

fn types(real: bool, weighted: bool) -> Vec<FunctionValueType> {
    let mut types = vec![
        DataType::Int64,
        if real {
            DataType::Float32
        } else {
            DataType::Float64
        },
    ];
    if weighted {
        types.push(DataType::Float64);
    }
    types
        .into_iter()
        .map(|ty| FunctionValueType::new(ty, true))
        .collect()
}
fn group(types: &[FunctionValueType], distinct: bool) -> PreparedAggregateHandle {
    let PreparedPureKernel::Aggregate(kernel) =
        prepare("numeric_histogram", types, distinct, false)
    else {
        panic!("group")
    };
    let DataType::Map(entry, false) = kernel.contract().final_type().data_type() else {
        panic!("map")
    };
    let DataType::Struct(fields) = entry.data_type() else {
        panic!("entries")
    };
    assert_eq!(fields.len(), 2);
    for field in fields {
        assert_eq!(field.data_type(), types[1].data_type());
    }
    kernel
}
fn assert_width(out: &ArrayRef, expected: &DataType) {
    let maps = read::<MapArray>(out).unwrap();
    assert_eq!(maps.keys().data_type(), expected);
    assert_eq!(maps.values().data_type(), expected);
}

fn entries(out: &ArrayRef, i: usize) -> Vec<(f64, f64)> {
    let maps = read::<MapArray>(out).unwrap();
    assert!(!maps.is_null(i));
    let row = maps.value(i);
    let values = |array: &ArrayRef| -> Vec<f64> {
        if let Ok(x) = read::<Float32Array>(array) {
            x.values().iter().copied().map(f64::from).collect()
        } else {
            read::<Float64Array>(array).unwrap().values().to_vec()
        }
    };
    values(row.column(0))
        .into_iter()
        .zip(values(row.column(1)))
        .collect()
}

fn binary(bytes: &[u8]) -> ArrayRef {
    Arc::new(BinaryArray::from(vec![bytes]))
}

#[derive(Debug, PartialEq)]
enum ResultValue {
    Bytes(Vec<u8>),
    Map(Option<Vec<(f64, f64)>>),
}
fn run(
    kernel: &PreparedAggregateHandle,
    batches: &[Vec<ArrayRef>],
) -> Result<ResultValue, EvaluationFailure> {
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
        if output.data_type() == &DataType::Binary {
            return Ok(ResultValue::Bytes(
                read::<BinaryArray>(&output)?.value(0).to_vec(),
            ));
        }
        Ok(ResultValue::Map(
            (!output.is_null(0)).then(|| entries(&output, 0)),
        ))
    })();
    drop(groups);
    clean(&host);
    result
}

fn window(
    sparse: bool,
    types: &[FunctionValueType],
    distinct: bool,
    columns: &[ArrayRef],
    ranges: &[(usize, usize)],
) -> Vec<Vec<(f64, f64)>> {
    let PreparedPureKernel::Window(kernel) = prepare("numeric_histogram", types, distinct, true)
    else {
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
    if sparse {
        for i in (0..rows).rev() {
            let (_, out, _) = partition
                .evaluate(Selection::try_sparse(rows, &[i]).unwrap(), 1, &control)
                .inspect(|out| assert_window(kernel.contract(), out))
                .unwrap()
                .into_parts();
            assert_width(&out, types[1].data_type());
            results.push(entries(&out, 0));
        }
        results.reverse();
    } else {
        let (_, out, _) = partition
            .evaluate(Selection::all(rows), rows, &control)
            .inspect(|out| assert_window(kernel.contract(), out))
            .unwrap()
            .into_parts();
        assert_width(&out, types[1].data_type());
        results.extend((0..rows).map(|i| entries(&out, i)));
    }
    partition.finish(&control).unwrap();
    drop(partition);
    assert_eq!(kernel.finalization(), WindowFinalization::PerRow);
    let streamed = crate::aggregate_window_adapter::stream::tests::stream_snapshots(
        kernel,
        columns,
        ranges,
        host.clone(),
        &control,
    );
    for (out, expected) in streamed.iter().zip(&results) {
        assert_width(out, types[1].data_type());
        assert_eq!(&entries(out, 0), expected);
    }
    drop(streamed);
    clean(&host);
    results
}

#[test]
fn four_overloads_keep_map_width_and_distinct_phase_tags() {
    let mut tags = std::collections::HashSet::new();
    for real in [true, false] {
        for weighted in [true, false] {
            let types = types(real, weighted);
            let kernel = group(&types, false);
            let stages = kernel.local_stages().unwrap();
            let x: ArrayRef = if real {
                Arc::new(Float32Array::from(vec![3.0, 7.0]))
            } else {
                Arc::new(Float64Array::from(vec![3.0, 7.0]))
            };
            let mut columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![2, 2])), x];
            let w = if weighted { 1.5 } else { 1.0 };
            if weighted {
                columns.push(Arc::new(Float64Array::from(vec![w, w])));
            }
            assert_eq!(
                window(false, &types, false, &columns, &[(0, 1), (0, 2)])[1],
                [(3.0, w), (7.0, w)]
            );
            let ResultValue::Bytes(part) = run(stages.partial(), &[columns]).unwrap() else {
                panic!()
            };
            assert!(tags.insert(part[0]));
            let ResultValue::Bytes(empty) = run(stages.partial(), &[]).unwrap() else {
                panic!()
            };
            assert_eq!(empty, [part[0], 0]);
            let finish = |bytes: &[u8]| run(stages.final_stage(), &[vec![binary(bytes)]]);
            assert_eq!(finish(&empty).unwrap(), ResultValue::Map(None));
            let merged = run(
                stages.final_stage(),
                &[
                    vec![binary(&empty)],
                    vec![binary(&part)],
                    vec![binary(&part)],
                ],
            )
            .unwrap();
            assert_eq!(
                merged,
                ResultValue::Map(Some(vec![(3.0, 2.0 * w), (7.0, 2.0 * w)]))
            );
            let mut foreign = part.clone();
            foreign[0] ^= 1;
            for bytes in [&foreign[..], &part[..3], &[part[0], 2], &[part[0], 0, 0]] {
                assert!(matches!(
                    finish(bytes),
                    Err(EvaluationFailure::Kernel(KernelFailure::Internal(_)))
                ));
            }
        }
    }
}

#[test]
fn sparse_selection_still_compacts_every_prefix_and_every_repeated_frame() {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![2; 4])),
        Arc::new(Float64Array::from(vec![0., 2., 4., 3.])),
    ];
    for sparse in [true, false] {
        let out = window(
            sparse,
            &types(false, false),
            false,
            &columns,
            &[(0, 1), (0, 2), (0, 3), (0, 4)],
        );
        assert_eq!(out[3], [(1., 2.), (3.5, 2.)]);
        let out = window(
            sparse,
            &types(false, false),
            false,
            &columns,
            &[(0, 3), (0, 2), (0, 4), (1, 4)],
        );
        assert_eq!(out[2], [(0., 1.), (3., 3.)]);
        let negative: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![2; 3])),
            Arc::new(Float64Array::from(vec![0., 1., 2.])),
            Arc::new(Float64Array::from(vec![-1., 2., 4.])),
        ];
        let out = window(sparse, &types(false, true), false, &negative, &[(0, 3); 3]);
        assert_eq!(out, [vec![(2., 4.)], vec![(2., 5.)], vec![(2., 5.)]]);
    }
}

#[test]
fn distinct_keeps_bucket_count_and_weight_and_normalizes_signed_zero() {
    let types = types(false, true);
    let kernel = group(&types, true);
    assert!(kernel.local_stages().is_none());
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![2, 2, 3, 2])),
        Arc::new(Float64Array::from(vec![0., -0., 0., 0.])),
        Arc::new(Float64Array::from(vec![2., 2., 2., 3.])),
    ];
    let out = window(
        true,
        &types,
        true,
        &columns,
        &[(0, 1), (0, 2), (0, 4), (2, 4)],
    );
    assert_eq!(
        out,
        [
            vec![(0., 2.)],
            vec![(0., 2.)],
            vec![(0., 7.)],
            vec![(0., 5.)]
        ]
    );
    assert_eq!(
        run(&kernel, &[columns]).unwrap(),
        ResultValue::Map(Some(out[2].clone()))
    );
}

#[test]
fn real_partials_preserve_double_weights_until_the_final_map() {
    let kernel = group(&types(true, true), false);
    let stages = kernel.local_stages().unwrap();
    let partial = |weight: f64| {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![2])),
            Arc::new(Float32Array::from(vec![7.])),
            Arc::new(Float64Array::from(vec![weight])),
        ];
        let ResultValue::Bytes(bytes) = run(stages.partial(), &[columns]).unwrap() else {
            panic!()
        };
        vec![binary(&bytes)]
    };
    let result = run(
        stages.final_stage(),
        &[partial(16_777_217.), partial(-16_777_216.)],
    )
    .unwrap();
    assert_eq!(result, ResultValue::Map(Some(vec![(7., 1.)])));
}
