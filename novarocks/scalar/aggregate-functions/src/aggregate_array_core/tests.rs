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

//! Observe private typed output errors and the exact ordering checkpoint.
use super::*;
use novarocks_failure_types::{FailureClass, FailureProjection};
use novarocks_functions::FunctionValueType;
use novarocks_functions::testkit::EvaluationRecorder;
use std::error::Error;

#[test]
fn actual_whole_array_numeric_refusal_keeps_the_integer_source() {
    for (ty, value) in [
        (DataType::Int8, 128),
        (DataType::Int16, 32768),
        (DataType::Int32, i64::from(i32::MAX) + 1),
    ] {
        let failure = build_scalar_array(
            &ty,
            None,
            vec![Some(&Scalar::Int64(value))],
            &mut ScalarWork::new(None),
        )
        .unwrap_err();
        assert_eq!(
            failure.failure_fact(),
            novarocks_functions::DataFailureReason::NumericOutOfRange.failure_fact()
        );
        let KernelFailure::Source(source) = failure else {
            panic!("actual numeric source required")
        };
        assert!(
            source
                .source()
                .unwrap()
                .source()
                .unwrap()
                .is::<std::num::TryFromIntError>()
        );
    }
}

#[test]
fn actual_list_constructor_refusal_releases_its_input_field() {
    let field = Arc::new(Field::new("ResourceExhausted", DataType::Int64, false));
    let weak = Arc::downgrade(&field);
    let ty = DataType::List(field.clone());
    let allocator = HostAggregateAllocator::try_new(Arc::new(
        novarocks_functions::UnaccountedAggregateStateAllocator,
    ))
    .unwrap();
    let mut items = ScalarVec::with_capacity_in(1, allocator);
    items.push(None);
    let failure = build_scalar_array(
        &ty,
        None,
        vec![Some(&TrackedAggScalarValue::List(
            novarocks_functions::aggregate_scalar::ScalarSlice::from_exact(items),
        ))],
        &mut ScalarWork::new(None),
    )
    .unwrap_err();
    assert_eq!(failure.failure_fact().class(), FailureClass::Invariant);
    let KernelFailure::Source(source) = failure else {
        panic!("actual Arrow source required")
    };
    assert!(
        source
            .source()
            .unwrap()
            .source()
            .unwrap()
            .is::<arrow_schema::ArrowError>()
    );
    drop(ty);
    drop(field);
    assert!(weak.upgrade().is_none());
}

#[test]
fn array_order_places_nan_with_nested_unordered_values_and_keeps_peers_stable() {
    let values = [
        [Some(Scalar::Int64(0)), None],
        [Some(Scalar::Int64(1)), Some(Scalar::Float64(f64::NAN))],
        [Some(Scalar::Int64(2)), Some(Scalar::Float64(1.0))],
        [Some(Scalar::Int64(3)), Some(Scalar::Float64(-1.0))],
        [Some(Scalar::Int64(4)), Some(Scalar::Float64(-f64::NAN))],
    ];
    for (ascending, first, expected) in [
        (true, true, [0, 1, 4, 3, 2]),
        (true, false, [3, 2, 1, 4, 0]),
        (false, true, [0, 2, 3, 1, 4]),
        (false, false, [1, 4, 2, 3, 0]),
    ] {
        let keys = [RetainedOrder::new(
            &FunctionValueType::new(DataType::Float64, true),
            ascending,
            first,
        )];
        let mut rows = values.each_ref().map(|r| r.as_slice());
        sort_rows(&mut rows, &keys, &mut ScalarWork::new(None)).unwrap();
        assert_eq!(
            rows.map(|r| match r[0] {
                Some(Scalar::Int64(id)) => id,
                _ => panic!(),
            }),
            expected
        );
    }
}

#[test]
fn array_order_first_control_refusal_has_no_footer() {
    use std::{
        sync::atomic::{AtomicUsize, Ordering as AtomicOrdering},
        time::Duration,
    };
    struct NoFooter(AtomicUsize);
    impl KernelEvaluationControl for NoFooter {
        fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
            match self.0.fetch_add(1, AtomicOrdering::SeqCst) {
                0 => Ok(()),
                1 => Err(KernelFailure::Cancelled),
                _ => panic!("no footer after sort cancellation"),
            }
        }
        fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
            panic!("sort does not wait")
        }
    }
    let control = NoFooter(AtomicUsize::new(0));
    let mut checkpoints = EvaluationCheckpoints::new(&control);
    let mut work = ScalarWork::new(Some(&mut checkpoints));
    let left = [
        None,
        Some(TrackedAggScalarValue::<HostAggregateAllocator>::Float64(
            f64::NAN,
        )),
    ];
    let right = [None, Some(TrackedAggScalarValue::Float64(1.0))];
    let mut rows = (0..512)
        .map(|i| {
            if i % 2 == 0 {
                left.as_slice()
            } else {
                right.as_slice()
            }
        })
        .collect::<Vec<_>>();
    let key = RetainedOrder::new(
        &FunctionValueType::new(DataType::Float64, false),
        true,
        false,
    );
    assert!(matches!(
        sort_rows(&mut rows, &[key], &mut work),
        Err(KernelFailure::Cancelled)
    ));
    assert_eq!(control.0.load(AtomicOrdering::SeqCst), 2);
}

fn allocator() -> HostAggregateAllocator {
    HostAggregateAllocator::try_new(Arc::new(
        novarocks_functions::UnaccountedAggregateStateAllocator,
    ))
    .unwrap()
}

// The private run addresses distinguish stable appends from a rebuilt Vec.
// The independent Arrow input supplies the expected order and nulls.
#[test]
fn ordinary_array_merge_keeps_positions_and_candidates_across_runs() {
    use arrow_array::StringArray;
    let mut state = ArrayAggState::new(allocator());
    let empty = ArrayAggState::new(allocator());
    let control = EvaluationRecorder::new(false, None);
    let work = &mut EvaluationCheckpoints::new(&control);
    let item = Arc::new(Field::new("item", DataType::Utf8, true));
    let list_type = DataType::List(item.clone());
    let declaration = FunctionValueType::new(DataType::Utf8, true);
    let spec = ArrayAggConfig {
        declaration: declaration.value_type(),
        ordering: &[],
        output_type: &list_type,
        intermediate_type: Some(&list_type),
    };
    let values = (0..4096)
        .map(|i| match i {
            1 => Some("x".repeat(70001)),
            i if i % 17 == 0 => None,
            _ => Some(format!("value-{}", i % 71)),
        })
        .collect::<Vec<_>>();
    let input: ArrayRef = Arc::new(ListArray::new(
        item.clone(),
        OffsetBuffer::new(vec![0_i32, 1, 4096].into()),
        Arc::new(StringArray::from(values.clone())),
        None,
    ));
    merge_row(&mut state, &spec, None, &input, 0, work).unwrap();
    let first = state.rows.row(0).as_ptr();
    merge_row(&mut state, &spec, None, &input, 1, work).unwrap();
    assert_eq!(state.rows.row(0).as_ptr(), first);
    let build = |intermediate| {
        let states = [&state, &empty].into_iter();
        build_array(&spec, states, intermediate, &mut ScalarWork::new(None)).unwrap()
    };
    let partial = build(true);
    let partial = partial.as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(partial.value_offsets(), &[0, 4096, 4096]);
    assert!(partial.is_valid(1));
    let output = build(false);
    let output = output.as_any().downcast_ref::<ListArray>().unwrap();
    assert!(output.is_null(1));
    for actual in [partial, output] {
        let actual = actual
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(actual.iter().eq(values.iter().map(Option::as_deref)));
    }
}

fn typed(ty: &FunctionValueType) -> DistinctValues {
    use novarocks_value_arrays::hash_eq::PreparedKeyOperations;
    DistinctValues::Typed(
        PreparedKeyOperations::prepare_observed::<std::convert::Infallible>(
            ty,
            novarocks_scalar_types::KeyRelation::Identical,
            &mut |_| Ok(()),
        )
        .unwrap(),
    )
}

// Only a chosen hash can put unequal values into one candidate group.
#[test]
fn array_distinct_compares_complete_values_that_share_a_hash() {
    use novarocks_value_arrays::hash_eq::KeyRows;
    let ty = FunctionValueType::new(DataType::Int64, true);
    let DistinctValues::Typed(operations) = typed(&ty) else {
        unreachable!("typed identity")
    };
    let array: ArrayRef = Arc::new(Int64Array::from(vec![3, 5, 3, 7, 5, 7]));
    let bound = operations
        .bind_observed::<std::convert::Infallible>(&array, KeyRows::All, &mut |_| Ok(()))
        .unwrap();
    let mut rows = Rows::new(allocator());
    let mut seen = SeenValues::new(allocator());
    let control = EvaluationRecorder::new(false, None);
    let work = &mut EvaluationCheckpoints::new(&control);
    let mut kept = Vec::new();
    for row in 0..array.len() {
        let first = seen
            .admit_hashed(11, (&operations, &bound, row), &rows, work)
            .unwrap();
        if let Some(first) = first {
            let value = array.as_any().downcast_ref::<Int64Array>().unwrap();
            rows.append(std::iter::once(Some(Scalar::Int64(value.value(row)))))
                .unwrap();
            seen.record(first, rows.len() - 1);
            kept.push(row);
        }
    }
    assert_eq!(kept, [0, 1, 3]);
}

// The expectation follows the statement order instead: sort every row stably,
// then drop each value equal to an earlier one.
#[test]
fn array_distinct_keeps_the_first_arrival_that_a_stable_sort_would_keep() {
    let ty = FunctionValueType::new(DataType::Float64, true);
    let distinct = typed(&ty);
    let list = DataType::List(Arc::new(Field::new("item", DataType::Float64, true)));
    let nan = f64::from_bits(0x7ff8_0000_0000_0041);
    let other_nan = f64::from_bits(0xfff8_0000_0000_0042);
    let forward = vec![
        Some(1.0),
        Some(0.0),
        None,
        Some(-0.0),
        Some(nan),
        Some(1.0),
        None,
        Some(other_nan),
        Some(-2.0),
    ];
    let backward = forward.iter().rev().copied().collect::<Vec<_>>();
    let same = |a: Option<f64>, b: Option<f64>| match (a, b) {
        (Some(a), Some(b)) => a == b || (a.is_nan() && b.is_nan()),
        (a, b) => a.is_none() && b.is_none(),
    };
    for input in [forward, backward] {
        let array: ArrayRef = Arc::new(Float64Array::from(input.clone()));
        for order in [
            None,
            Some((true, true)),
            Some((true, false)),
            Some((false, false)),
        ] {
            let mut expected = input.clone();
            if let Some((ascending, nulls_first)) = order {
                expected.sort_by(|&a, &b| {
                    if same(a, b) {
                        return Ordering::Equal;
                    }
                    match (a, b) {
                        (None, _) if nulls_first => Ordering::Less,
                        (_, None) if nulls_first => Ordering::Greater,
                        (None, _) => Ordering::Greater,
                        (_, None) => Ordering::Less,
                        // NaN takes the NULL side before the direction applies.
                        (Some(a), Some(b)) => {
                            let ordering = match (a.is_nan(), b.is_nan()) {
                                (true, _) if nulls_first => Ordering::Less,
                                (true, _) => Ordering::Greater,
                                (_, true) if nulls_first => Ordering::Greater,
                                (_, true) => Ordering::Less,
                                _ => a.partial_cmp(&b).unwrap(),
                            };
                            if ascending {
                                ordering
                            } else {
                                ordering.reverse()
                            }
                        }
                    }
                });
            }
            let mut unique: Vec<Option<f64>> = Vec::new();
            for value in expected {
                if !unique.iter().any(|&kept| same(kept, value)) {
                    unique.push(value);
                }
            }
            let ordering = order
                .map(|(ascending, nulls_first)| [RetainedOrder::new(&ty, ascending, nulls_first)]);
            let spec = ArrayAggConfig {
                declaration: ty.value_type(),
                ordering: ordering.as_ref().map_or(&[], |keys| keys.as_slice()),
                output_type: &list,
                intermediate_type: None,
            };
            let control = EvaluationRecorder::new(false, None);
            let work = &mut EvaluationCheckpoints::new(&control);
            let mut state = ArrayAggState::new(allocator());
            let bound = distinct.bind(&array, work).unwrap();
            for row in 0..array.len() {
                let columns = std::iter::repeat_n((&array, row), 1 + spec.ordering.len());
                update_row(&mut state, &spec, Some(&bound), columns, work).unwrap();
            }
            let output = build_array(
                &spec,
                [&state].into_iter(),
                false,
                &mut ScalarWork::new(None),
            )
            .unwrap();
            let output = output.as_any().downcast_ref::<ListArray>().unwrap();
            let actual = output.values().as_any().downcast_ref::<Float64Array>();
            let bits = |values: Vec<Option<f64>>| {
                values
                    .into_iter()
                    .map(|value| value.map(f64::to_bits))
                    .collect::<Vec<_>>()
            };
            assert_eq!(
                bits(actual.unwrap().iter().collect()),
                bits(unique),
                "{input:?} {order:?}"
            );
        }
    }
}

// Repeated batches must not leave rows, keys or index entries behind.
#[test]
fn array_distinct_state_is_bounded_by_its_classes_not_its_input() {
    const CLASSES: usize = 1000;
    let ty = FunctionValueType::new(DataType::Int64, false);
    let distinct = typed(&ty);
    let list = DataType::List(Arc::new(Field::new("item", DataType::Int64, true)));
    let array: ArrayRef = Arc::new(Int64Array::from_iter_values(0..CLASSES as i64));
    let ordering = [RetainedOrder::new(&ty, false, false)];
    let control = EvaluationRecorder::new(false, None);
    let work = &mut EvaluationCheckpoints::new(&control);
    for ordering in [&[][..], &ordering[..]] {
        let spec = ArrayAggConfig {
            declaration: ty.value_type(),
            ordering,
            output_type: &list,
            intermediate_type: ordering.is_empty().then_some(&list),
        };
        let bound = distinct.bind(&array, work).unwrap();
        let mut state = ArrayAggState::new(allocator());
        let mut retained = None;
        for _ in 0..5 {
            for row in 0..CLASSES {
                let columns = std::iter::repeat_n((&array, row), 1 + ordering.len());
                update_row(&mut state, &spec, Some(&bound), columns, work).unwrap();
            }
            assert_eq!(state.rows.len(), CLASSES);
            assert_eq!(state.seen.as_ref().unwrap().len(), CLASSES);
            let bytes = state.retained_bytes();
            assert_eq!(*retained.get_or_insert(bytes), bytes);
        }
        if ordering.is_empty() {
            let mut scalar_work = ScalarWork::new(None);
            let wire = build_array(&spec, [&state].into_iter(), true, &mut scalar_work).unwrap();
            let (elements, _) = merge_input_list_array(&wire).unwrap();
            assert_eq!(elements.value_length(0) as usize, CLASSES);
            let bound = distinct.bind(elements.values(), work).unwrap();
            let mut merged = ArrayAggState::new(allocator());
            for _ in 0..3 {
                merge_row(&mut merged, &spec, Some(&bound), &wire, 0, work).unwrap();
                assert_eq!(merged.rows.len(), CLASSES);
                assert_eq!(merged.seen.as_ref().unwrap().len(), CLASSES);
            }
        }
        state.clear();
        assert!(state.is_empty());
        assert_eq!(state.retained_bytes(), 0);
    }
}
