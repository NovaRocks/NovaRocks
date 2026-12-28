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

use super::{prepare, prepare_ordered};
use crate::aggregate_n_largeint_resources::tests::{Host, clean, control};
use arrow_array::{
    Array, ArrayRef, BinaryArray, Float32Array, Float64Array, Int64Array, StringArray,
};
use arrow_schema::DataType;
use novarocks_functions::testkit::output_contract::{assert_aggregate, assert_window};
use novarocks_functions::{public_qdigest::PublicQDigest, *};
use novarocks_scalar_types::ValueLogicalType;
use std::{
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicI64, AtomicUsize, Ordering},
    },
    time::Duration,
};

fn numeric(ty: DataType) -> FunctionValueType {
    FunctionValueType::new(ty, true)
}
fn digest(domain: ValueLogicalType) -> FunctionValueType {
    FunctionValueType::try_with_logical_type(DataType::Binary, true, domain).unwrap()
}
fn ordered(
    name: &str,
    types: &[FunctionValueType],
    distinct: bool,
    window: bool,
) -> PreparedPureKernel {
    ordered_by(name, types, distinct, window, numeric(DataType::Utf8))
}

fn ordered_by(
    name: &str,
    types: &[FunctionValueType],
    distinct: bool,
    window: bool,
    order: FunctionValueType,
) -> PreparedPureKernel {
    ordered_with_key(
        name,
        types,
        distinct,
        window,
        order,
        AggregateOrderKey {
            ascending: true,
            nulls_first: false,
        },
    )
}

fn ordered_with_key(
    name: &str,
    types: &[FunctionValueType],
    distinct: bool,
    window: bool,
    order: FunctionValueType,
    key: AggregateOrderKey,
) -> PreparedPureKernel {
    let args = types
        .iter()
        .cloned()
        .chain([order])
        .map(|value_type| FunctionArgument::Value {
            value_type,
            constant: None,
        })
        .collect::<Vec<_>>();
    prepare_ordered(name, &args, distinct, window, Arc::from([key]))
}
fn grouped(prepared: PreparedPureKernel) -> PreparedAggregateHandle {
    let PreparedPureKernel::Aggregate(kernel) = prepared else {
        panic!("expected aggregate")
    };
    kernel
}
fn binary(values: &ArrayRef) -> &BinaryArray {
    values.as_any().downcast_ref().unwrap()
}

fn run(
    kernel: &PreparedAggregateHandle,
    batches: &[Vec<ArrayRef>],
) -> Result<ArrayRef, EvaluationFailure> {
    inspect_run(kernel, batches, std::convert::identity)
}

// Invocation diagnostics may retain a host grant. Read and drop the original
// cause before asserting that all grants have been returned.
fn inspect_run<T>(
    kernel: &PreparedAggregateHandle,
    batches: &[Vec<ArrayRef>],
    inspect: impl FnOnce(Result<ArrayRef, EvaluationFailure>) -> T,
) -> T {
    let host = Arc::new(Host::default());
    let control = control(&host, None);
    let result = (|| -> Result<ArrayRef, EvaluationFailure> {
        let mut groups =
            AggregateStateColumn::try_new(kernel.clone(), host.clone(), NonZeroUsize::MIN)?;
        groups.push(&control)?;
        for columns in batches {
            let rows = columns[0].len();
            let arguments = columns
                .iter()
                .map(EvaluatedArgument::Column)
                .collect::<Vec<_>>();
            let mapping = vec![0; rows];
            let selection = Selection::all(rows);
            if kernel.contract().phase().consumes_logical_arguments() {
                let (args, order) =
                    arguments.split_at(kernel.contract().call().logical_argument_count());
                let input = SelectedAggregateUpdateInput::try_new(
                    kernel.contract(),
                    selection,
                    args,
                    order,
                    &control,
                )?;
                groups
                    .prepare_update_batch_evaluation(&mapping, input, &control)?
                    .run(&control)?;
            } else {
                let input = SelectedAggregateMergeInput::try_new(
                    kernel.contract(),
                    selection,
                    arguments[0],
                    &control,
                )?;
                groups
                    .prepare_merge_batch_evaluation(&mapping, input, &control)?
                    .run(&control)?;
            }
            let allocated = host
                .ledger
                .lock()
                .unwrap()
                .blocks
                .iter()
                .map(|(_, layout)| layout.size())
                .sum::<usize>();
            assert_eq!(
                allocated,
                groups.backing_bytes() + groups.retained_heap_bytes()
            );
        }
        groups
            .emit_evaluation(&[0], 1, &control)
            .inspect(|out| assert_aggregate(kernel.contract(), out))
    })();
    // The emitted buffers retain their allocation grant until their last
    // reader drops them. Keep only a test-owned copy for the next stage.
    let result = result.map(|output| {
        let detached = binary(&output).iter().collect::<BinaryArray>();
        Arc::new(detached) as ArrayRef
    });
    let result = inspect(result);
    clean(&host);
    result
}

fn reject_truncated_phase(kernel: &PreparedAggregateHandle, partial: &ArrayRef) {
    let truncated = &binary(partial).value(0)[..3];
    let column = Arc::new(BinaryArray::from(vec![truncated])) as ArrayRef;
    assert!(matches!(
        run(kernel, &[vec![column]]),
        Err(EvaluationFailure::Kernel(KernelFailure::Internal(_)))
    ));
}

#[test]
fn nine_builds_and_one_generic_merge_preserve_domain_and_reject_foreign_stage_tags() {
    let mut builds = std::collections::HashSet::new();
    let mut merges = std::collections::HashSet::new();
    let mut tags = std::collections::HashSet::new();
    let mut previous = None;
    for (domain, array) in [
        (
            ValueLogicalType::QDigestBigint,
            Arc::new(Int64Array::from(vec![2, 9])) as ArrayRef,
        ),
        (
            ValueLogicalType::QDigestReal,
            Arc::new(Float32Array::from(vec![2.0, 9.0])) as ArrayRef,
        ),
        (
            ValueLogicalType::QDigestDouble,
            Arc::new(Float64Array::from(vec![2.0, 9.0])) as ArrayRef,
        ),
    ] {
        let columns: [ArrayRef; 3] = [
            array,
            Arc::new(Int64Array::from(vec![2, 1])),
            Arc::new(Float64Array::from(vec![0.1, 0.1])),
        ];
        for arity in 1..=3 {
            let types = columns[..arity]
                .iter()
                .map(|a| numeric(a.data_type().clone()))
                .collect::<Vec<_>>();
            let build = grouped(prepare("qdigest_agg", &types, false, false));
            assert_eq!(build.contract().final_type().logical_type(), domain);
            assert!(builds.insert(build.contract().call().selected().overload.clone()));
            let stages = build.local_stages().unwrap();
            let partial = run(stages.partial(), &[columns[..arity].to_vec()]).unwrap();
            assert!(tags.insert(binary(&partial).value(0)[0]));
            if let Some(other) = previous.take() {
                assert!(run(stages.final_stage(), &[vec![other]]).is_err());
            }
            reject_truncated_phase(stages.final_stage(), &partial);
            previous = Some(partial.clone());
            let result = run(stages.final_stage(), &[vec![partial]]).unwrap();
            let direct = run(&build, &[columns[..arity].to_vec()]).unwrap();
            assert_eq!(binary(&result), binary(&direct));
            let merge = grouped(prepare("merge", &[digest(domain)], false, false));
            assert_eq!(merge.contract().final_type().logical_type(), domain);
            merges.insert(merge.contract().call().selected().overload.clone());
            let stages = merge.local_stages().unwrap();
            let part = run(stages.partial(), &[vec![result]]).unwrap();
            if arity == 1 {
                assert!(tags.insert(binary(&part).value(0)[0]));
            }
            reject_truncated_phase(stages.final_stage(), &part);
            let merged = run(stages.final_stage(), &[vec![part]]).unwrap();
            assert_eq!(binary(&merged), binary(&direct));
        }
    }
    assert_eq!((builds.len(), merges.len(), tags.len()), (9, 1, 12));
}

#[test]
fn ordered_group_chooses_first_participating_accuracy_across_batches() {
    let types = [
        numeric(DataType::Float32),
        numeric(DataType::Int64),
        numeric(DataType::Float64),
    ];
    let build = grouped(ordered("qdigest_agg", &types, false, false));
    assert!(build.local_stages().is_none());
    assert!(build.contract().merge_state().is_none());
    let batch = |key: &str, value: f32, accuracy: f64| -> Vec<ArrayRef> {
        vec![
            Arc::new(Float32Array::from(vec![value])),
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Float64Array::from(vec![accuracy])),
            Arc::new(StringArray::from(vec![key])),
        ]
    };
    let result = run(&build, &[batch("z", 9.0, 0.1), batch("a", 2.0, 0.2)]).unwrap();
    let bytes = binary(&result).value(0);
    assert_eq!(f64::from_le_bytes(bytes[1..9].try_into().unwrap()), 0.2);
    let merge = grouped(ordered(
        "merge",
        &[digest(ValueLogicalType::QDigestReal)],
        false,
        false,
    ));
    let output = run(
        &merge,
        &[vec![result.clone(), Arc::new(StringArray::from(vec!["x"]))]],
    )
    .unwrap();
    assert_eq!(binary(&output), binary(&result));
}

#[test]
fn distinct_tracks_the_entire_sample_and_preserves_the_first_signed_zero() {
    let types = [numeric(DataType::Float64), numeric(DataType::Int64)];
    let build = grouped(prepare("qdigest_agg", &types, true, false));
    let batch = |value, weight| -> Vec<ArrayRef> {
        vec![
            Arc::new(Float64Array::from(vec![value])),
            Arc::new(Int64Array::from(vec![weight])),
        ]
    };
    let out = run(&build, &[batch(-0.0, 1), batch(0.0, 1), batch(-0.0, 2)]).unwrap();
    let bytes = binary(&out).value(0);
    assert_eq!(i64::from_le_bytes(bytes[25..33].try_into().unwrap()), -1);
    assert_eq!(i64::from_le_bytes(bytes[33..41].try_into().unwrap()), -1);
    assert_eq!(f64::from_le_bytes(bytes[46..54].try_into().unwrap()), 3.0);
    let plain = grouped(prepare("qdigest_agg", &types, false, false));
    let all_null: Vec<ArrayRef> = vec![
        Arc::new(Float64Array::from(vec![None])),
        Arc::new(Int64Array::from(vec![0])),
    ];
    let stages = plain.local_stages().unwrap();
    let empty = run(stages.partial(), &[all_null]).unwrap();
    assert_eq!(binary(&empty).value(0)[1..], [0]);
    assert!(
        run(stages.final_stage(), &[vec![empty]])
            .unwrap()
            .is_null(0)
    );
}

#[derive(Default)]
struct Clock {
    seconds: AtomicI64,
    reads: AtomicUsize,
}

impl KernelEvaluationControl for Clock {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        assert!(units <= MAX_UNOBSERVED_KERNEL_WORK);
        Ok(())
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("QDigest window never waits")
    }
    fn monotonic_host_seconds(&self) -> Result<i64, KernelFailure> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        Ok(self.seconds.load(Ordering::SeqCst))
    }
}

fn decaying_inputs(host: &Arc<Host>, clock: &Clock) -> (ArrayRef, ArrayRef) {
    let mut payloads = Vec::new();
    for number in [9, 2, 7] {
        let mut slot = None;
        PublicQDigest::update(&mut slot, number, 1, 0.1, host.clone(), clock).unwrap();
        let mut bytes = slot.unwrap().serialize(clock).unwrap().to_vec();
        bytes[9..17].copy_from_slice(&0.01_f64.to_le_bytes());
        bytes[17..25].copy_from_slice(&100_i64.to_le_bytes());
        payloads.push(bytes);
    }
    let input: ArrayRef = Arc::new(BinaryArray::from_iter_values(
        payloads.iter().map(Vec::as_slice),
    ));
    let order: ArrayRef = Arc::new(StringArray::from(vec!["z", "a", "c"]));
    (input, order)
}

#[test]
fn ordered_decaying_window_reuses_measured_bytes_after_the_clock_advances() {
    let PreparedPureKernel::Window(window) = ordered(
        "merge",
        &[digest(ValueLogicalType::QDigestBigint)],
        false,
        true,
    ) else {
        panic!("expected window")
    };
    let host = Arc::new(Host::default());
    let clock = Clock::default();
    clock.seconds.store(160, Ordering::SeqCst);
    let (input, order) = decaying_inputs(&host, &clock);
    let logical = [EvaluatedArgument::Column(&input)];
    let keys = [EvaluatedArgument::Column(&order)];
    let full =
        FullPartitionWindowInput::try_new(window.contract(), 3, &logical, &keys, &clock).unwrap();
    let peers = [WindowRowRange { start: 0, end: 3 }];
    let frames = [(0, 2), (0, 3), (1, 3)].map(|(start, end)| WindowRowRange { start, end });
    let input = WindowPartitionInput::try_new(full, &peers, &frames, &clock).unwrap();
    let mut partition = window
        .clone()
        .begin_owned_partition_evaluated(
            input,
            WindowInvocationContext::partition(0, 0),
            host.clone(),
            &clock,
        )
        .unwrap();
    let reads = clock.reads.load(Ordering::SeqCst);
    assert!(reads > 0);
    clock.seconds.store(230, Ordering::SeqCst);
    for selected in [&[0, 1][..], &[2][..]] {
        let (_, out, _) = partition
            .evaluate(
                Selection::try_sparse(3, selected).unwrap(),
                selected.len(),
                &clock,
            )
            .inspect(|out| assert_window(window.contract(), out))
            .unwrap()
            .into_parts();
        for bytes in binary(&out).iter().flatten() {
            assert_eq!(i64::from_le_bytes(bytes[17..25].try_into().unwrap()), 160);
        }
        assert_eq!(out.null_count(), 0);
    }
    assert_eq!(clock.reads.load(Ordering::SeqCst), reads);
    partition.finish(&clock).unwrap();
    drop(partition);
    clean(&host);
}

#[test]
fn qdigest_grouped_order_compares_retained_uuid_and_list_keys_in_their_sql_domains() {
    use arrow_array::{FixedSizeBinaryArray, ListArray, types::Int64Type};
    let types = [
        numeric(DataType::Int64),
        numeric(DataType::Int64),
        numeric(DataType::Float64),
    ];
    let uuid = FixedSizeBinaryArray::try_from_iter([[0xff; 16], [0x00; 16]].into_iter()).unwrap();
    let array = ListArray::from_iter_primitive::<Int64Type, _, _>([
        Some(vec![Some(2), None]),
        Some(vec![Some(2), Some(3)]),
    ]);
    let uuid_type = FunctionValueType::try_with_logical_type(
        DataType::FixedSizeBinary(16),
        true,
        ValueLogicalType::Uuid,
    )
    .unwrap();
    for (ty, column) in [
        (uuid_type, Arc::new(uuid) as ArrayRef),
        (
            numeric(array.data_type().clone()),
            Arc::new(array) as ArrayRef,
        ),
    ] {
        let kernel = grouped(ordered_by("qdigest_agg", &types, false, false, ty));
        let result = run(
            &kernel,
            &[vec![
                Arc::new(Int64Array::from(vec![7, 8])),
                Arc::new(Int64Array::from(vec![1, 1])),
                Arc::new(Float64Array::from(vec![0.1, 0.2])),
                column,
            ]],
        )
        .unwrap();
        assert_eq!(
            f64::from_le_bytes(binary(&result).value(0)[1..9].try_into().unwrap()),
            0.2
        );
    }
}

fn ordered_window(
    prepared: PreparedPureKernel,
    columns: &[ArrayRef],
) -> Result<BinaryArray, String> {
    let PreparedPureKernel::Window(window) = prepared else {
        panic!("expected window")
    };
    let host = Arc::new(Host::default());
    let control = control(&host, None);
    let result = (|| -> Result<BinaryArray, WindowEvaluationFailure> {
        let args = columns
            .iter()
            .map(EvaluatedArgument::Column)
            .collect::<Vec<_>>();
        let rows = columns[0].len();
        let (logical, keys) = args.split_at(args.len() - 1);
        let full =
            FullPartitionWindowInput::try_new(window.contract(), rows, logical, keys, &control)?;
        let all = WindowRowRange {
            start: 0,
            end: rows,
        };
        let frames = vec![all; rows];
        let input =
            WindowPartitionInput::try_new(full, std::slice::from_ref(&all), &frames, &control)?;
        let mut partition = window.clone().begin_owned_partition_evaluated(
            input,
            WindowInvocationContext::partition(0, 0),
            host.clone(),
            &control,
        )?;
        let output = partition
            .evaluate(Selection::all(rows), rows, &control)
            .inspect(|out| assert_window(window.contract(), out))?;
        partition.finish(&control)?;
        Ok(binary(output.values()).iter().collect())
    })()
    .map_err(|cause| cause.to_string());
    clean(&host);
    result
}

#[test]
fn qdigest_declared_float_order_selects_first_sample_and_first_decoder_error() {
    let inputs = [
        numeric(DataType::Int64),
        numeric(DataType::Int64),
        numeric(DataType::Float64),
    ];
    let digests = [digest(ValueLogicalType::QDigestBigint)];
    let keys: ArrayRef = Arc::new(Float64Array::from(vec![1.0, f64::NAN]));
    let build = vec![
        Arc::new(Int64Array::from(vec![2, 9])) as ArrayRef,
        Arc::new(Int64Array::from(vec![1, 1])),
        Arc::new(Float64Array::from(vec![0.1, 0.2])),
        keys.clone(),
    ];
    let parts = [0, 1].map(|i| build.iter().map(|a| a.slice(i, 1)).collect::<Vec<_>>());
    // Version zero needs a body, version one is rejected before the body.
    let corrupt = vec![
        Arc::new(BinaryArray::from(vec![&[0_u8][..], &[1_u8][..]])) as ArrayRef,
        keys,
    ];
    for (ascending, nulls_first, precision, first_error) in [
        (true, true, 0.2, "Invalid format"),
        (true, false, 0.1, "Invalid qdigest binary payload"),
        (false, true, 0.1, "Invalid qdigest binary payload"),
        (false, false, 0.2, "Invalid format"),
    ] {
        let prepare = |name: &str, types: &[FunctionValueType], window| {
            ordered_with_key(
                name,
                types,
                false,
                window,
                numeric(DataType::Float64),
                AggregateOrderKey {
                    ascending,
                    nulls_first,
                },
            )
        };
        let group = grouped(prepare("qdigest_agg", &inputs, false));
        assert!(group.contract().merge_state().is_none());
        let output = run(&group, &parts).unwrap();
        let over = ordered_window(prepare("qdigest_agg", &inputs, true), &build).unwrap();
        for bytes in [binary(&output).value(0), over.value(0), over.value(1)] {
            assert_eq!(
                f64::from_le_bytes(bytes[1..9].try_into().unwrap()),
                precision
            );
        }
        let merge = grouped(prepare("merge", &digests, false));
        let group_error = inspect_run(&merge, std::slice::from_ref(&corrupt), |result| {
            result.unwrap_err().to_string()
        });
        let window_error = ordered_window(prepare("merge", &digests, true), &corrupt).unwrap_err();
        for cause in [group_error, window_error] {
            assert!(
                cause.contains(first_error),
                "expected {first_error}, got {cause}"
            );
        }
    }
}

#[test]
fn segmented_merge_reads_the_clock_only_for_real_joins_and_retains_each_snapshot() {
    use crate::aggregate_window_adapter::stream::tests::{
        Segments, controlled_step, frame, start_checked,
    };
    use novarocks_scalar_types::WindowFrameExclusion::NoOthers;
    let PreparedPureKernel::Window(window) = ordered(
        "merge",
        &[digest(ValueLogicalType::QDigestBigint)],
        false,
        true,
    ) else {
        panic!("expected window")
    };
    let host = Arc::new(Host::default());
    let clock = Clock::default();
    clock.seconds.store(160, Ordering::SeqCst);
    let (input, order) = decaying_inputs(&host, &clock);
    let view = Segments::new(&[input], &[order], 1);
    let mut cursor = start_checked(
        window,
        WindowInvocationContext::partition(0, 0),
        WindowClass::Partition,
        host.clone(),
        &clock,
    )
    .unwrap();
    let mut results = Vec::new();
    for (i, (lower, end)) in [(0, 2), (0, 3), (1, 3)].into_iter().enumerate() {
        let row = frame(i, lower, end, NoOthers);
        let before = clock.reads.load(Ordering::SeqCst);
        let WindowRowResult::Value(value) =
            controlled_step(cursor.as_mut(), &view, row, &clock).unwrap()
        else {
            panic!("missing QDigest result")
        };
        let after = clock.reads.load(Ordering::SeqCst);
        assert_eq!(after - before, end - lower - 1);
        clock.seconds.store(230, Ordering::SeqCst);
        let WindowRowResult::Value(replayed) =
            controlled_step(cursor.as_mut(), &view, row, &clock).unwrap()
        else {
            panic!("missing cached QDigest")
        };
        assert!(Arc::ptr_eq(&value, &replayed));
        assert_eq!(clock.reads.load(Ordering::SeqCst), after);
        results.push(value);
    }
    drop(cursor);
    for (array, expected) in results.iter().zip([160, 230, 230]) {
        let bytes = binary(array).value(0);
        assert_eq!(
            i64::from_le_bytes(bytes[17..25].try_into().unwrap()),
            expected
        );
    }
    {
        let ledger = host.ledger.lock().unwrap();
        assert!(ledger.granted_bytes > ledger.released_bytes || !ledger.blocks.is_empty());
    }
    drop(results);
    clean(&host);
}

#[test]
fn segmented_qdigest_distinct_uses_the_retained_order_tuple() {
    use crate::aggregate_window_adapter::stream::tests::{
        Segments, controlled_step, frame, start_checked,
    };
    use novarocks_scalar_types::WindowFrameExclusion::NoOthers;
    let input: ArrayRef = Arc::new(Int64Array::from(vec![2, 2, 9]));
    let order: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let ty = numeric(DataType::Int64);
    let host = Arc::new(Host::default());
    let clock = Clock::default();
    for (prepared, expected) in [
        (
            ordered_with_key(
                "qdigest_agg",
                std::slice::from_ref(&ty),
                true,
                true,
                ty.clone(),
                AggregateOrderKey {
                    ascending: false,
                    nulls_first: false,
                },
            ),
            2,
        ),
        (
            prepare("qdigest_agg", std::slice::from_ref(&ty), true, true),
            9,
        ),
    ] {
        let PreparedPureKernel::Window(window) = prepared else {
            panic!("expected window")
        };
        let mut cursor = start_checked(
            window,
            WindowInvocationContext::partition(0, 0),
            WindowClass::Partition,
            host.clone(),
            &clock,
        )
        .unwrap();
        let view = Segments::new(
            std::slice::from_ref(&input),
            std::slice::from_ref(&order),
            2,
        );
        for i in 0..3 {
            let WindowRowResult::Value(value) =
                controlled_step(cursor.as_mut(), &view, frame(i, 0, i + 1, NoOthers), &clock)
                    .unwrap()
            else {
                panic!("missing QDigest result")
            };
            let digest =
                PublicQDigest::from_bytes(binary(&value).value(0), host.clone(), &clock).unwrap();
            assert_eq!(
                digest.value_at(0.5, &clock).unwrap(),
                if i == 2 { expected } else { 2 }
            );
        }
    }
    clean(&host);
}
