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

use super::*;
use crate::aggregate_fold_tests::{prepare, run_columns};
use novarocks_functions::testkit::output_contract::{assert_aggregate, assert_window};

fn types(ty: DataType, arity: usize) -> Vec<FunctionValueType> {
    vec![FunctionValueType::new(ty, true); arity]
}

fn grouped(name: &str, types: &[FunctionValueType], distinct: bool) -> PreparedAggregateHandle {
    let PreparedPureKernel::Aggregate(kernel) = prepare(name, types, distinct, false) else {
        panic!("expected aggregate")
    };
    kernel
}

fn map(array: &ArrayRef) -> &MapArray {
    array.as_any().downcast_ref().unwrap()
}

fn ints(column: &ArrayRef) -> Vec<Option<i64>> {
    column
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .iter()
        .collect()
}

#[test]
fn histogram_merges_named_and_rgb_red_as_distinct_color_keys() {
    use arrow_array::Int32Array;
    use novarocks_scalar_types::ValueLogicalType;

    let color =
        FunctionValueType::try_with_logical_type(DataType::Int32, true, ValueLogicalType::Color)
            .unwrap();
    let kernel = grouped("histogram", &[color], false);
    let stages = kernel.local_stages().unwrap();
    for stage in [stages.partial(), stages.final_stage()] {
        let key = stage.contract().final_type().child_at(0).unwrap();
        assert_eq!(key.logical_type(), ValueLogicalType::Color);
    }
    let left = run_columns(
        stages.partial(),
        &[Arc::new(Int32Array::from(vec![-2, 0xff0000]))],
    );
    let right = run_columns(
        stages.partial(),
        &[Arc::new(Int32Array::from(vec![Some(-2), None]))],
    );
    let parts = arrow_select::concat::concat(&[left.as_ref(), right.as_ref()]).unwrap();
    let output = run_columns(stages.final_stage(), &[parts]);
    let keys = map(&output)
        .keys()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let entries: Vec<_> = keys.iter().zip(ints(map(&output).values())).collect();
    assert_eq!(entries.len(), 2);
    assert!(entries.contains(&(Some(-2), Some(2))));
    assert!(entries.contains(&(Some(0xff0000), Some(1))));
}

#[test]
fn map_aggregates_share_checked_identities_and_merge_real_partial_maps() {
    let keys: ArrayRef = Arc::new(arrow_array::Float64Array::from(vec![
        Some(-0.0),
        Some(0.0),
        None,
    ]));
    let values: ArrayRef = Arc::new(Int64Array::from(vec![None, Some(7), Some(9)]));
    let hist = grouped("histogram", &types(DataType::Float64, 1), false);
    let input_map = run_columns(&hist, std::slice::from_ref(&keys));
    for (name, inputs) in [
        ("histogram", vec![keys.clone()]),
        ("multimap_agg", vec![keys.clone(), values]),
        ("map_union", vec![input_map]),
    ] {
        let args = inputs
            .iter()
            .map(|a| FunctionValueType::new(a.data_type().clone(), true))
            .collect::<Vec<_>>();
        let kernel = grouped(name, &args, false);
        let PreparedPureKernel::Window(window) = prepare(name, &args, false, true) else {
            panic!()
        };
        let id = &kernel.contract().call().selected().overload;
        assert_eq!(
            id,
            &window
                .contract()
                .aggregate()
                .unwrap()
                .call()
                .selected()
                .overload
        );
        let stages = kernel.local_stages().unwrap();
        for stage in [stages.partial(), stages.final_stage()] {
            assert_eq!(id, &stage.contract().call().selected().overload);
            assert_eq!(
                kernel.contract().state_format(),
                stage.contract().state_format()
            );
        }
        let part = run_columns(stages.partial(), &inputs);
        let parts = arrow_select::concat::concat(&[part.as_ref(), part.as_ref()]).unwrap();
        // A sliced state column has a nonzero first offset into the child arrays.
        let sliced = arrow_select::concat::concat(&[part.as_ref(), parts.as_ref()])
            .unwrap()
            .slice(1, 2);
        let output = run_columns(stages.final_stage(), &[sliced]);
        assert_eq!(map(&output).value_offsets(), &[0, 1]);
        let payload = map(&output).values();
        match name {
            "histogram" => assert_eq!(ints(payload), [Some(4)]),
            "map_union" => assert_eq!(ints(payload), [Some(2)]),
            _ => assert_eq!(
                ints(
                    &payload
                        .as_any()
                        .downcast_ref::<ListArray>()
                        .unwrap()
                        .value(0)
                ),
                [None, Some(7), None, Some(7)]
            ),
        }
    }
}

#[test]
fn multimap_distinct_tracks_the_key_and_nullable_value_together() {
    let kernel = grouped("multimap_agg", &types(DataType::Int64, 2), true);
    let output = run_columns(
        &kernel,
        &[
            Arc::new(Int64Array::from(vec![1, 1, 1, 2, 2, 1])),
            Arc::new(Int64Array::from(vec![
                None,
                None,
                Some(4),
                Some(4),
                None,
                Some(4),
            ])),
        ],
    );
    let lists = map(&output)
        .values()
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    assert_eq!(ints(&lists.value(0)), [None, Some(4)]);
    assert_eq!(ints(&lists.value(1)), [Some(4), None]);
}

#[test]
fn histogram_window_rebuilds_sliding_distinct_and_releases_its_partition() {
    use crate::aggregate_n_largeint_resources::tests::{Host, clean, control};
    let args = types(DataType::Int64, 1);
    let values: ArrayRef = Arc::new(Int64Array::from(vec![
        Some(2),
        Some(3),
        Some(2),
        None,
        None,
    ]));
    let PreparedPureKernel::Window(window) = prepare("histogram", &args, true, true) else {
        panic!()
    };
    let host = Arc::new(Host::default());
    let control = control(&host, None);
    let columns = [EvaluatedArgument::Column(&values)];
    let full =
        FullPartitionWindowInput::try_new(window.contract(), 5, &columns, &[], &control).unwrap();
    let peers = [WindowRowRange { start: 0, end: 5 }];
    let frames = [1usize, 2, 3, 4, 5].map(|end| WindowRowRange {
        start: end.saturating_sub(2),
        end,
    });
    let input = WindowPartitionInput::try_new(full, &peers, &frames, &control).unwrap();
    let mut partition = window
        .clone()
        .begin_owned_partition_evaluated(
            input,
            WindowInvocationContext::partition(0, 0),
            host.clone(),
            &control,
        )
        .unwrap();
    let (_, out, _) = partition
        .evaluate(Selection::all(5), 5, &control)
        .inspect(|out| assert_window(window.contract(), out))
        .unwrap()
        .into_parts();
    partition.finish(&control).unwrap();
    drop(partition);
    clean(&host);
    let map = map(&out);
    assert_eq!(map.value_offsets(), &[0, 1, 3, 5, 6, 6]);
    assert!(map.is_null(4));
    assert_eq!(ints(map.values()), [Some(1); 6]);
    assert_eq!(
        ints(map.keys()),
        [Some(2), Some(2), Some(3), Some(3), Some(2), Some(2)]
    );
}

// Collectors receive the same logical rows with the order key on its own
// channel. Verify the installed grouped and window owners against one oracle.
fn ordered_collection(
    name: &str,
    columns: &[ArrayRef],
    key_type: &FunctionValueType,
    key: AggregateOrderKey,
    window: bool,
    inspect: impl FnOnce(&ArrayRef),
) {
    use crate::aggregate_fold_tests::prepare_ordered;
    use crate::aggregate_n_largeint_resources::tests::{Host, clean, control};
    let arguments = columns[..columns.len() - 1]
        .iter()
        .map(|array| FunctionValueType::new(array.data_type().clone(), true))
        .chain([key_type.clone()])
        .map(|value_type| FunctionArgument::Value {
            value_type,
            constant: None,
        })
        .collect::<Vec<_>>();
    let prepared = prepare_ordered(name, &arguments, false, window, Arc::from([key]));
    let host = Arc::new(Host::default());
    let control = control(&host, None);
    let rows = columns[0].len();
    let channels = columns
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    let (logical, order) = channels.split_at(columns.len() - 1);
    let out = match prepared {
        PreparedPureKernel::Aggregate(handle) => {
            assert!(handle.local_stages().is_none());
            let mut states = AggregateStateColumn::try_new(
                handle.clone(),
                host.clone(),
                std::num::NonZeroUsize::MIN,
            )
            .unwrap();
            states.push(&control).unwrap();
            let input = SelectedAggregateUpdateInput::try_new(
                handle.contract(),
                Selection::all(rows),
                logical,
                order,
                &control,
            )
            .unwrap();
            states
                .prepare_update_batch_evaluation(&vec![0; rows], input, &control)
                .unwrap()
                .run(&control)
                .unwrap();
            states
                .emit_evaluation(&[0], 1, &control)
                .inspect(|out| assert_aggregate(handle.contract(), out))
                .unwrap()
        }
        PreparedPureKernel::Window(kernel) => {
            let full = FullPartitionWindowInput::try_new(
                kernel.contract(),
                rows,
                logical,
                order,
                &control,
            )
            .unwrap();
            let all = WindowRowRange {
                start: 0,
                end: rows,
            };
            let frames = vec![all; rows];
            let input =
                WindowPartitionInput::try_new(full, std::slice::from_ref(&all), &frames, &control)
                    .unwrap();
            let mut partition = kernel
                .clone()
                .begin_owned_partition_evaluated(
                    input,
                    WindowInvocationContext::partition(0, 0),
                    host.clone(),
                    &control,
                )
                .unwrap();
            let output = partition
                .evaluate(Selection::try_sparse(rows, &[0]).unwrap(), 1, &control)
                .inspect(|out| assert_window(kernel.contract(), out))
                .unwrap();
            partition.finish(&control).unwrap();
            let expected = output.into_parts().1;
            use crate::aggregate_window_adapter::stream::tests::{
                Segments, controlled_step, frame, start_checked,
            };
            use novarocks_scalar_types::WindowFrameExclusion::NoOthers;
            let (values, keys) = columns.split_at(columns.len() - 1);
            let view = Segments::new(values, keys, 2);
            let mut cursor = start_checked(
                kernel.clone(),
                WindowInvocationContext::partition(0, 0),
                WindowClass::Partition,
                host.clone(),
                &control,
            )
            .unwrap();
            let WindowRowResult::Value(checked) = controlled_step(
                cursor.as_mut(),
                &view,
                frame(0, 0, rows, NoOthers),
                &control,
            )
            .unwrap() else {
                panic!("missing collection")
            };
            assert_eq!(expected.to_data(), checked.to_data());
            checked
        }
        _ => panic!("expected collection aggregate"),
    };
    inspect(&out);
    drop(out);
    clean(&host);
}

#[test]
fn ordered_collections_agree_in_groups_and_windows_on_all_four_float_orders() {
    use arrow_array::{BooleanArray, Float64Array, StringArray};
    let key_type = FunctionValueType::new(DataType::Float64, true);
    let order: ArrayRef = Arc::new(Float64Array::from(vec![
        Some(1.0),
        None,
        Some(f64::NAN),
        Some(-1.0),
    ]));
    let ids: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3, 4]));
    let map_key: ArrayRef = Arc::new(Int64Array::from(vec![9; 4]));
    let text = |values: Vec<&str>| Arc::new(StringArray::from(values)) as ArrayRef;
    let concat = [
        text(vec!["p", "n", "a", "m"]),
        text(vec![""; 4]),
        Arc::new(BooleanArray::from(vec![true; 4])),
        text(vec!["..."; 4]),
        Arc::new(BooleanArray::from(vec![false; 4])),
        order.clone(),
    ];
    for window in [false, true] {
        ordered_collection(
            "array_agg",
            &[concat[0].slice(0, 3), order.slice(0, 3)],
            &key_type,
            AggregateOrderKey {
                ascending: true,
                nulls_first: true,
            },
            window,
            |lists| {
                let labels = lists.as_any().downcast_ref::<ListArray>().unwrap().value(0);
                let labels = labels.as_any().downcast_ref::<StringArray>().unwrap();
                assert_eq!(
                    labels.iter().collect::<Vec<_>>(),
                    [Some("n"), Some("a"), Some("p")]
                );
            },
        );
    }
    for (ascending, nulls_first, expected, labels) in [
        (true, true, [2, 3, 4, 1], "namp"),
        (true, false, [4, 1, 3, 2], "mpan"),
        (false, true, [2, 1, 4, 3], "npma"),
        (false, false, [3, 1, 4, 2], "apmn"),
    ] {
        let key = AggregateOrderKey {
            ascending,
            nulls_first,
        };
        for window in [false, true] {
            let check = |lists: &ArrayRef| {
                let list = lists.as_any().downcast_ref::<ListArray>().unwrap();
                assert_eq!(ints(&list.value(0)), expected.map(Some));
            };
            ordered_collection(
                "array_agg",
                &[ids.clone(), order.clone()],
                &key_type,
                key,
                window,
                check,
            );
            ordered_collection(
                "multimap_agg",
                &[map_key.clone(), ids.clone(), order.clone()],
                &key_type,
                key,
                window,
                |multi| check(map(multi).values()),
            );
            ordered_collection("listagg", &concat, &key_type, key, window, |out| {
                assert_eq!(
                    out.as_any().downcast_ref::<StringArray>().unwrap().value(0),
                    labels
                );
            });
        }
    }
}

#[test]
fn ordered_collections_retain_number_varbinary_and_fixed_array_keys_without_emitting_them() {
    use arrow_array::{BinaryViewArray, FixedSizeListArray, LargeBinaryArray};
    use novarocks_scalar_types::{Number, ValueLogicalType};
    let numbers = ["2", "10", "-1", "NaN"].map(|text| text.parse::<Number>().unwrap());
    let numeric = LargeBinaryArray::from_iter_values(numbers.iter().map(Number::as_bytes));
    let number_type = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Number,
    )
    .unwrap();
    let bytes = BinaryViewArray::from(vec![&b"ab"[..], &b"ac"[..], &b"a"[..], &b"z"[..]]);
    let arrays = FixedSizeListArray::new(
        Arc::new(arrow_schema::Field::new("item", DataType::Int64, false)),
        2,
        Arc::new(Int64Array::from(vec![0, 2, 0, 10, 0, -1, 0, 30])),
        None,
    );
    let ids: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3, 4]));
    let map_key: ArrayRef = Arc::new(Int64Array::from(vec![9; 4]));
    let key = AggregateOrderKey {
        ascending: true,
        nulls_first: true,
    };
    // NUMBER places NaN after all finite numbers in both unordered modes.
    for (key_type, order) in [
        (number_type, Arc::new(numeric) as ArrayRef),
        (
            FunctionValueType::new(DataType::BinaryView, true),
            Arc::new(bytes) as ArrayRef,
        ),
        (
            FunctionValueType::new(arrays.data_type().clone(), true),
            Arc::new(arrays) as ArrayRef,
        ),
    ] {
        for window in [false, true] {
            let check = |lists: &ArrayRef| {
                let list = lists.as_any().downcast_ref::<ListArray>().unwrap();
                assert_eq!(ints(&list.value(0)), [Some(3), Some(1), Some(2), Some(4)]);
            };
            ordered_collection(
                "array_agg",
                &[ids.clone(), order.clone()],
                &key_type,
                key,
                window,
                check,
            );
            ordered_collection(
                "multimap_agg",
                &[map_key.clone(), ids.clone(), order.clone()],
                &key_type,
                key,
                window,
                |multi| check(map(multi).values()),
            );
        }
    }
}

#[test]
fn segmented_map_folds_append_only_new_contributions_and_rebuild_after_a_slide() {
    use crate::aggregate_n_largeint_resources::tests::{Host, clean, control};
    use crate::aggregate_window_adapter::stream::tests::{
        Segments, controlled_step, frame, start_checked,
    };
    use novarocks_scalar_types::WindowFrameExclusion::NoOthers;
    let host = Arc::new(Host::default());
    let control = control(&host, None);
    let keys: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3, 4]));
    let values: ArrayRef = Arc::new(Int64Array::from(vec![2, 3, 4, 5]));
    let hist = grouped("histogram", &types(DataType::Int64, 1), false);
    let maps = (0..4)
        .map(|i| run_columns(&hist, &[keys.slice(i, 1)]))
        .collect::<Vec<_>>();
    let maps =
        arrow_select::concat::concat(&maps.iter().map(|m| m.as_ref()).collect::<Vec<_>>()).unwrap();
    for (name, columns) in [
        ("histogram", vec![keys.clone()]),
        ("map_union", vec![maps]),
        ("multimap_agg", vec![keys, values]),
    ] {
        let args = columns
            .iter()
            .map(|col| FunctionValueType::new(col.data_type().clone(), true))
            .collect::<Vec<_>>();
        let PreparedPureKernel::Window(kernel) = prepare(name, &args, false, true) else {
            panic!("missing MAP window")
        };
        let mut cursor = start_checked(
            kernel,
            WindowInvocationContext::partition(0, 0),
            WindowClass::Partition,
            host.clone(),
            &control,
        )
        .unwrap();
        let view = Segments::new(&columns, &[], 2);
        for (i, (lower, end, updates)) in [(0, 1, 1), (0, 3, 2), (0, 3, 0), (2, 4, 2)]
            .into_iter()
            .enumerate()
        {
            let before = view.reads.get();
            let WindowRowResult::Value(value) = controlled_step(
                cursor.as_mut(),
                &view,
                frame(i, lower, end, NoOthers),
                &control,
            )
            .unwrap() else {
                panic!("missing {name}")
            };
            let expected = (lower..end)
                .map(|i| Some((i + 1) as i64))
                .collect::<Vec<_>>();
            assert_eq!(ints(map(&value).keys()), expected);
            assert_eq!(view.reads.get() - before, updates * columns.len());
        }
    }
    clean(&host);
}
