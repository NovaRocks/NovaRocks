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
            vec![Some(
                &TrackedAggScalarValue::<HostAggregateAllocator>::Int64(value),
            )],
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
    use novarocks_functions::FunctionValueType;
    type Scalar = TrackedAggScalarValue<HostAggregateAllocator>;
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
    use novarocks_functions::{
        FunctionValueType, KernelEvaluationControl, kernel_input::EvaluationCheckpoints,
    };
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

// The private run addresses distinguish stable appends from a rebuilt Vec.
// The independent Arrow input supplies the expected order and nulls.
#[test]
fn ordinary_array_merge_keeps_positions_and_candidates_across_runs() {
    use arrow_array::StringArray;
    let allocator = HostAggregateAllocator::try_new(Arc::new(
        novarocks_functions::UnaccountedAggregateStateAllocator,
    ))
    .unwrap();
    let mut state = ArrayAggState::new(allocator.clone());
    let empty = ArrayAggState::new(allocator);
    let mut work = ScalarWork::new(None);
    let item = Arc::new(Field::new("item", DataType::Utf8, true));
    let list_type = DataType::List(item.clone());
    let spec = ArrayAggConfig {
        distinct: false,
        ordering: &[],
        output_type: &list_type,
        intermediate_type: Some(&list_type),
        input_arg_type: Some(item.data_type()),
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
    merge_row(&mut state, &input, 0, &[], &mut work).unwrap();
    let first = state.rows.row(0).as_ptr();
    merge_row(&mut state, &input, 1, &[], &mut work).unwrap();
    assert_eq!(state.rows.row(0).as_ptr(), first);
    let partial = build_array(&spec, [&state, &empty].into_iter(), true, &mut work).unwrap();
    let partial = partial.as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(partial.value_offsets(), &[0, 4096, 4096]);
    assert!(partial.is_valid(1));
    let output = build_array(&spec, [&state, &empty].into_iter(), false, &mut work).unwrap();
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
