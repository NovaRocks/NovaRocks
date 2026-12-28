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

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, Int64Array, LargeBinaryArray, ListArray, StructArray,
    types::{self, Float64Type, Int64Type},
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field};
use novarocks_collection_functions::CollectionFunctions;
use novarocks_functions::testkit::checked_evaluation::CheckedScalar;
use novarocks_functions::{
    DataFailureReason, EvaluatedArgument, FunctionArgument, FunctionArgumentType,
    FunctionBindingRequest,
    FunctionIntrinsicRowError::{MayRaise, NoRowError},
    FunctionKind, FunctionValueType, KernelFailure, ScalarEvaluationInstance, Selection,
    authoring::{
        ArgumentControl, FunctionNullBehavior,
        row::kernel_reason::ARRAY_ELEMENT_COMPARISON_INDETERMINATE,
    },
    binding_test_control, json_value,
    testkit::{
        CallBinding, CallCase, ControlEvent, CountingAllocator, EvaluationRecorder, Injection,
        bundle_metadata,
        scalar::{
            ExpectedRow,
            ExpectedRow::{SqlNull, Value},
            ScalarCase, ScalarReport, check_scalar,
        },
    },
};
use novarocks_scalar_types::{
    ValueField, ValueKind, ValueLayout, ValueLogicalType, ValueTypeRef, ValueTypeStorageLifetime,
};

use super::{
    catalogue, kernels,
    map::{instance, list, maps},
    nullable_argument, prepare, resolve_exact_scalar,
};

fn ty(array: &ArrayRef) -> FunctionValueType {
    FunctionValueType::new(array.data_type().clone(), true)
}

fn run(
    name: &str,
    inputs: &[ArrayRef],
    expected: &ArrayRef,
    rows: &[ExpectedRow<'_>],
    sources: &[(usize, usize)],
) -> ScalarReport {
    let arguments = inputs
        .iter()
        .map(|input| FunctionArgument::Value {
            value_type: ty(input),
            constant: None,
        })
        .collect::<Vec<_>>();
    let values = inputs
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    let call = CallCase::scalar(name, catalogue(), CallBinding::User(name), &arguments);
    let result = ty(expected);
    let mut case = ScalarCase::new(call, rows.len(), &values, &result, Some(expected), rows);
    case.broadcast_sources = sources;
    let report = check_scalar(&case).unwrap();
    let effects = report.pair.call_effects();
    assert_eq!(effects.argument_control, ArgumentControl::OrderedNull);
    assert_eq!(effects.null_behavior, FunctionNullBehavior::Strict);
    assert_eq!(
        effects.own_row_error,
        if matches!(name, "contains" | "array_position" | "array_remove") {
            MayRaise
        } else {
            NoRowError
        }
    );
    assert_eq!(
        &*report.pair.bound().selected.argument_types,
        inputs
            .iter()
            .map(|a| FunctionArgumentType::Value(ty(a)))
            .collect::<Vec<_>>()
    );
    for kernel in kernels(&report.pair) {
        assert!(kernel.permits_selected_row_reuse());
        for i in 0..inputs.len() {
            assert!(kernel.supports_scalar_broadcast(i));
        }
        assert!(!kernel.supports_scalar_broadcast(inputs.len()));
    }
    report
}

pub(super) fn check(name: &str, inputs: &[ArrayRef], expected: ArrayRef, rows: &[ExpectedRow<'_>]) {
    run(name, inputs, &expected, rows, &[]);
}

fn check_array_lookup(
    name: &str,
    columns: [&ArrayRef; 2],
    expected: &ArrayRef,
    rows: &[ExpectedRow<'_>],
    sources: &[(usize, usize)],
    check_missing_host: bool,
) {
    use novarocks_functions::testkit::scalar::{ArgumentKind, RunShape};
    let inputs = columns.map(Arc::clone);
    let report = run(name, &inputs, expected, rows, sources);
    for &(argument, source_row) in sources {
        let trace = |shape| {
            &report
                .runs
                .iter()
                .find(|r| r.context.shape == Some(shape))
                .unwrap()
                .context
        };
        let scalar = trace(RunShape::BroadcastScalar {
            argument,
            source_row,
        });
        let column = trace(RunShape::BroadcastColumn {
            argument,
            source_row,
        });
        assert!(!scalar.selected_rows.is_empty());
        assert_eq!(scalar.selected_rows, column.selected_rows);
        assert_eq!(scalar.arguments[argument].kind, ArgumentKind::Scalar);
        assert_eq!(scalar.arguments[argument].rows, 1);
        assert_eq!(column.arguments[argument].kind, ArgumentKind::Column);
        assert_eq!(column.arguments[argument].rows, column.batch_rows);
    }
    if check_missing_host {
        for kernel in kernels(&report.pair) {
            assert!(matches!(
                ScalarEvaluationInstance::instantiate_with_allocator(kernel, None),
                Err(KernelFailure::InvalidProgram(_))
            ));
        }
    }
}

#[test]
fn selected_collection_shapes_preserve_recursive_equality() {
    let catalog = bundle_metadata(&[&CollectionFunctions]);
    let list = |ty| DataType::List(Arc::new(Field::new("item", ty, true)));
    for name in [
        "contains",
        "array_position",
        "array_remove",
        "array_distinct",
    ] {
        let mut arguments = vec![nullable_argument(list(DataType::Decimal256(60, 2)))];
        if name != "array_distinct" {
            arguments.push(nullable_argument(DataType::Decimal256(60, 2)));
        }
        let bound = resolve_exact_scalar(&catalog, name, &arguments);
        catalog
            .validate_bound(
                &bound,
                FunctionBindingRequest {
                    expected_result_type: None,
                    arguments: &arguments,
                    logical_argument_count: arguments.len(),
                },
                binding_test_control(),
            )
            .unwrap();
    }
    for name in ["contains", "array_position", "array_remove"] {
        let item = list(DataType::FixedSizeBinary(16));
        let arguments = [
            nullable_argument(list(item.clone())),
            nullable_argument(item),
        ];
        let bound = resolve_exact_scalar(&catalog, name, &arguments);
        catalog
            .validate_bound(
                &bound,
                FunctionBindingRequest {
                    expected_result_type: None,
                    arguments: &arguments,
                    logical_argument_count: 2,
                },
                binding_test_control(),
            )
            .unwrap();
    }
    for (name, types) in [
        ("flatten", vec![list(DataType::Int64)]),
        ("repeat", vec![DataType::Int64]),
        ("zip", vec![]),
        ("zip", vec![DataType::Int64]),
        ("map_entries", vec![DataType::Int64]),
    ] {
        let arguments = types.into_iter().map(nullable_argument).collect::<Vec<_>>();
        assert!(
            catalog
                .resolve_bound_user(
                    name,
                    FunctionKind::Scalar,
                    FunctionBindingRequest {
                        expected_result_type: None,
                        arguments: &arguments,
                        logical_argument_count: arguments.len(),
                    },
                    binding_test_control(),
                )
                .is_err(),
            "{name}"
        );
    }
    let arguments = [
        nullable_argument(list(DataType::Date32)),
        nullable_argument(list(DataType::Date32)),
    ];
    let bound = resolve_exact_scalar(&catalog, "arrays_overlap", &arguments);
    assert_eq!(bound.semantics.intrinsic_row_error, NoRowError);
}

#[test]
fn scalar_broadcast_differential_for_contains_and_array_position() {
    let wide: ArrayRef = Arc::new(ListArray::from_iter_primitive::<types::Int64Type, _, _>([
        Some(vec![Some(0)]),
        Some((0..2048).map(Some).chain([None]).collect()),
        None,
        Some(vec![Some(4)]),
        Some(vec![Some(0)]),
        Some(vec![None]),
        Some(vec![Some(4)]),
    ]));
    let wanted: ArrayRef = Arc::new(Int64Array::from(vec![
        Some(0),
        Some(1234),
        Some(1234),
        None,
        Some(7),
        Some(1),
        Some(4),
    ]));
    let row = |children: Vec<Option<i64>>| -> ArrayRef {
        Arc::new(StructArray::new(
            vec![Field::new("x", DataType::Int64, true)].into(),
            vec![Arc::new(Int64Array::from(children))],
            None,
        ))
    };
    let child = row(vec![
        Some(10),
        None,
        Some(30),
        Some(0),
        Some(11),
        Some(12),
        Some(13),
    ]);
    let row_list: ArrayRef = Arc::new(
        ListArray::try_new(
            Arc::new(Field::new("item", child.data_type().clone(), true)),
            OffsetBuffer::new(vec![0, 1, 2, 3, 4, 5, 6, 7].into()),
            child,
            Some(NullBuffer::from(vec![
                true, true, true, true, true, false, true,
            ])),
        )
        .unwrap(),
    );
    let row_probe = row(vec![
        Some(10),
        Some(12),
        None,
        Some(0),
        Some(14),
        Some(11),
        Some(13),
    ]);

    let cases: [(&str, ArrayRef, ArrayRef, ExpectedRow<'_>, &str); 2] = [
        (
            "contains",
            Arc::new(BooleanArray::from(vec![
                Some(true),
                Some(true),
                None,
                None,
                Some(false),
                None,
                Some(true),
            ])),
            Arc::new(BooleanArray::from(vec![
                Some(true),
                None,
                None,
                Some(true),
                Some(false),
                None,
                Some(true),
            ])),
            ExpectedRow::SqlNull,
            "contains does not support indeterminate element comparisons",
        ),
        (
            "array_position",
            Arc::new(Int64Array::from(vec![
                Some(1),
                Some(1235),
                None,
                None,
                Some(0),
                Some(0),
                Some(1),
            ])),
            Arc::new(Int64Array::from(vec![
                Some(1),
                None,
                None,
                Some(1),
                Some(0),
                None,
                Some(1),
            ])),
            ExpectedRow::Value,
            "array_position does not support indeterminate element comparisons",
        ),
    ];
    for (name, flat_expected, row_expected, flat_null_element, message) in cases {
        let flat_rows = [
            Value,
            Value,
            SqlNull,
            SqlNull,
            Value,
            flat_null_element,
            Value,
        ];
        for (sources, check_missing_host) in [
            ([(0, 1), (1, 1)], true),
            ([(0, 1), (1, 3)], false),
            ([(0, 2), (1, 1)], false),
        ] {
            check_array_lookup(
                name,
                [&wide, &wanted],
                &flat_expected,
                &flat_rows,
                &sources,
                check_missing_host,
            );
        }

        let error = ExpectedRow::RowError {
            reason: DataFailureReason::Domain(ARRAY_ELEMENT_COMPARISON_INDETERMINATE),
            message,
            public_diagnostic: None,
        };
        let row_expectations = [Value, error.clone(), error, Value, Value, SqlNull, Value];
        check_array_lookup(
            name,
            [&row_list, &row_probe],
            &row_expected,
            &row_expectations,
            &[(0, 1), (1, 1)],
            false,
        );
    }
}

fn integers(values: Vec<Option<i64>>) -> ArrayRef {
    Arc::new(Int64Array::from(values))
}

fn lists(values: Vec<Vec<Option<i64>>>) -> ArrayRef {
    Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(
        values.into_iter().map(Some),
    ))
}

#[test]
fn first_hit_hides_later_indeterminate_comparisons_and_keeps_the_result_charged() {
    let input = list(
        lists(vec![vec![Some(7)], vec![None], vec![None], vec![Some(7)]]),
        &[0, 2, 2, 4],
        None,
    );
    let probe = lists(vec![vec![Some(7)]; 3]);
    for name in ["contains", "array_position"] {
        let expected: ArrayRef = if name == "contains" {
            Arc::new(BooleanArray::from(vec![Some(true), None]))
        } else {
            integers(vec![Some(1), None])
        };
        for kernel in kernels(&prepare(name, &[ty(&input), ty(&probe)])) {
            let host = Arc::new(CountingAllocator::new(usize::MAX));
            let mut call =
                ScalarEvaluationInstance::instantiate_with_allocator(kernel, Some(host.clone()))
                    .unwrap();
            let args = [&input, &probe].map(EvaluatedArgument::Column);
            let rows = call
                .evaluate_checked(
                    Selection::try_sparse(3, &[0, 2]).unwrap(),
                    &args,
                    &EvaluationRecorder::new(false, None),
                )
                .unwrap();
            assert_eq!(rows.values().to_data(), expected.to_data());
            assert_eq!(rows.errors().len(), 1);
            assert_eq!(rows.errors()[0].selected_ordinal(), 1);
            assert_eq!(
                rows.errors()[0].reason(),
                DataFailureReason::Domain(ARRAY_ELEMENT_COMPARISON_INDETERMINATE)
            );
            drop(call);
            assert_ne!(host.outstanding(), 0);
            drop(rows);
            assert_eq!(host.outstanding(), 0);
        }
    }
}

#[test]
fn remove_rolls_back_an_adjacent_element_before_the_next_success() {
    let input = list(
        lists(vec![
            vec![Some(0)],
            vec![Some(1)],
            vec![Some(2)],
            vec![None],
            vec![Some(7)],
            vec![Some(3)],
        ]),
        &[0, 1, 2, 4, 4, 6],
        None,
    );
    let probe = lists(vec![vec![Some(7)]; 5]);
    let expected = list(
        lists(vec![vec![Some(0)], vec![Some(1)], vec![Some(3)]]),
        &[0, 1, 2, 2, 2, 3],
        Some(vec![true, true, false, true, true]),
    );
    let error = ExpectedRow::RowError {
        reason: DataFailureReason::Domain(ARRAY_ELEMENT_COMPARISON_INDETERMINATE),
        message: "array_remove does not support indeterminate element comparisons",
        public_diagnostic: None,
    };
    let report = run(
        "array_remove",
        &[input.clone(), probe.clone()],
        &expected,
        &[Value, Value, error, Value, Value],
        &[],
    );
    for kernel in kernels(&report.pair) {
        let arguments = [&input, &probe].map(EvaluatedArgument::Column);
        let rows = instance(kernel)
            .evaluate_checked(
                Selection::try_sparse(5, &[1, 2, 4]).unwrap(),
                &arguments,
                &EvaluationRecorder::new(false, None),
            )
            .unwrap();
        assert_eq!(rows.errors().len(), 1);
        assert_eq!(rows.errors()[0].selected_ordinal(), 1);
        let result = rows.values().as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(result.value_offsets(), [0, 1, 1, 2]);
        assert!(result.is_null(1));
        assert_eq!(
            result.values().to_data(),
            lists(vec![vec![Some(1)], vec![Some(3)]]).to_data()
        );
    }
    check(
        "array_remove",
        &[
            lists(vec![vec![Some(7), None, Some(8), Some(7), None]; 4]),
            integers(vec![Some(7); 4]),
        ],
        lists(vec![vec![None, Some(8), None]; 4]),
        &[Value, Value, Value, Value],
    );
}

#[test]
fn overlap_and_sequence_have_distinct_null_and_empty_rules() {
    let a = vec![Some(1), None, Some(2)];
    let b = vec![None, Some(2)];
    let inputs = [
        lists(vec![
            a.clone(),
            a.clone(),
            a.clone(),
            vec![Some(8)],
            b.clone(),
            a.clone(),
        ]),
        lists(vec![
            b.clone(),
            vec![],
            vec![None],
            b,
            a,
            vec![Some(1), Some(2)],
        ]),
    ];
    check(
        "arrays_overlap",
        &inputs,
        Arc::new(BooleanArray::from(vec![
            Some(true),
            Some(false),
            None,
            None,
            Some(true),
            Some(true),
        ])),
        &[Value, Value, SqlNull, SqlNull, Value, Value],
    );
    check(
        "contains_sequence",
        &inputs,
        Arc::new(BooleanArray::from(vec![
            true, true, true, false, false, false,
        ])),
        &[Value, Value, Value, Value, Value, Value],
    );
}

#[test]
fn identity_keeps_the_first_zero_nan_and_null_and_the_longer_side_in_scan_order() {
    let first = f64::from_bits(0x7ff8_0000_0000_0001);
    let other = f64::from_bits(0x7ff8_0000_0000_0002);
    let floats = |row: Vec<Option<f64>>| -> ArrayRef {
        Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>(
            vec![Some(row); 4],
        ))
    };
    let rows = [Value, Value, Value, Value];
    check(
        "array_distinct",
        &[floats(vec![
            Some(-0.),
            None,
            Some(first),
            Some(0.),
            Some(other),
            None,
        ])],
        floats(vec![Some(-0.), None, Some(first)]),
        &rows,
    );
    let short = floats(vec![Some(0.), Some(other)]);
    let equal = floats(vec![Some(first), Some(-0.)]);
    let long = floats(vec![Some(first), Some(-0.), Some(other)]);
    for inputs in [
        [equal.clone(), short.clone()],
        [long.clone(), short.clone()],
        [short, long],
    ] {
        check("array_intersect", &inputs, equal.clone(), &rows);
    }
    let lhs = vec![Some(2), Some(1), None, Some(3)];
    let rhs = vec![None, Some(3), Some(2), Some(2)];
    let longer = vec![None, Some(3), Some(3), Some(2), None];
    let inputs = [
        lists(vec![lhs.clone(), lhs.clone(), longer.clone(), vec![]]),
        lists(vec![rhs, longer, lhs, vec![None]]),
    ];
    check(
        "array_intersect",
        &inputs,
        lists(vec![
            vec![Some(2), None, Some(3)],
            vec![None, Some(3), Some(2)],
            vec![None, Some(3), Some(2)],
            vec![],
        ]),
        &rows,
    );
}

// Swapping these values between the same two keys preserves the additive
// MAP hash. The key hash differences are disjoint from the rotated value
// hash differences, so the two XOR terms still have the same sum.
fn colliding_maps(count: usize, pairs: usize) -> ArrayRef {
    let mut keys = Vec::new();
    let mut values = Vec::new();
    for mask in 0..count {
        for i in 0..pairs {
            let first = (i as i64 * 2) << 56;
            let second = first + (1 << 56);
            keys.extend([first, second]);
            values.extend(if mask & (1 << i) == 0 {
                [first, second]
            } else {
                [second, first]
            });
        }
    }
    let offsets: Vec<_> = (0..=count).map(|i| (i * 2 * pairs) as i32).collect();
    maps(
        Arc::new(Int64Array::from(keys)),
        Arc::new(Int64Array::from(values)),
        &offsets,
        None,
        false,
    )
}

#[test]
fn distinct_checks_identity_across_hash_collisions_and_map_permutations() {
    let maps_with_nulls = maps(
        integers(vec![Some(1), Some(2), Some(2), Some(1)]),
        integers(vec![None, Some(7), Some(7), None]),
        &[0, 2, 4],
        None,
        false,
    );
    for (values, survivors) in [(maps_with_nulls, 1), (colliding_maps(4, 1), 2)] {
        let input = list(values.clone(), &[0, values.len() as i32], None);
        let expected = list(values.slice(0, survivors), &[0, survivors as i32], None);
        for kernel in kernels(&prepare("array_distinct", &[ty(&input)])) {
            let host = Arc::new(CountingAllocator::new(usize::MAX));
            let args = [EvaluatedArgument::Column(&input)];
            let mut call = ScalarEvaluationInstance::instantiate_with_allocator(
                kernel.clone(),
                Some(host.clone()),
            )
            .unwrap();
            let result = call
                .evaluate_checked(
                    Selection::all(1),
                    &args,
                    &EvaluationRecorder::new(false, None),
                )
                .unwrap();
            assert_eq!(result.values().to_data(), expected.to_data());
            assert!(result.errors().is_empty());
            drop(result);
            drop(call);
            assert_eq!(host.outstanding(), 0);
            let denied = Arc::new(CountingAllocator::new(0));
            let mut call =
                ScalarEvaluationInstance::instantiate_with_allocator(kernel, Some(denied.clone()))
                    .unwrap();
            assert!(matches!(
                call.evaluate(
                    Selection::all(1),
                    &args,
                    &EvaluationRecorder::new(false, None)
                ),
                Err(KernelFailure::ResourceExhausted)
            ));
            assert_eq!(denied.outstanding(), 0);
        }
    }
}

pub(super) struct JsonInput;
impl json_value::JsonWork for JsonInput {
    type Reservation = ();
    fn step(&mut self) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn reserve(&mut self, _: usize) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn reserve_output(&mut self, _: usize) -> Result<(), KernelFailure> {
        Ok(())
    }
}

fn json_shape(kind: ValueKind, array: &ArrayRef) -> FunctionValueType {
    let storage = ValueTypeStorageLifetime::pure();
    FunctionValueType::try_from_value(
        ValueTypeRef::try_new(kind, true, storage.clone()).unwrap(),
        ValueLayout::try_new(array.data_type(), storage).unwrap(),
    )
    .unwrap()
}

#[test]
fn json_comparison_uses_native_keys_and_disables_reuse_in_both_relations() {
    let json = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Json,
    )
    .unwrap();
    let column = |text| -> ArrayRef {
        let bytes = json_value::parse(text, &mut JsonInput).unwrap();
        Arc::new(LargeBinaryArray::from(vec![bytes.as_slice()]))
    };
    let one = column("1");
    let decimal = column("1.0");
    assert_ne!(one.to_data(), decimal.to_data());
    let row = |value: &ArrayRef| -> ArrayRef {
        Arc::new(StructArray::new(
            vec![Field::new("x", DataType::LargeBinary, true)].into(),
            vec![value.clone()],
            None,
        ))
    };
    let map = |v: &ArrayRef| maps(integers(vec![Some(42)]), v.clone(), &[0, 1], None, false);
    let field = ValueField::new(
        "x",
        json.value_type().clone(),
        ValueTypeStorageLifetime::pure(),
    );
    let row_type = json_shape(
        ValueKind::Struct(vec![field].into_boxed_slice()),
        &row(&one),
    );
    let map_type = json_shape(
        ValueKind::Map {
            key: FunctionValueType::new(DataType::Int64, false)
                .value_type()
                .clone(),
            value: json.value_type().clone(),
        },
        &map(&one),
    );
    for (item, source, probe) in [
        (row_type, row(&one), row(&decimal)),
        (map_type, map(&one), map(&decimal)),
        (json, one, decimal),
    ] {
        let left = list(source, &[0, 1], None);
        let right = list(probe.clone(), &[0, 1], None);
        let array = json_shape(ValueKind::List(item.value_type().clone()), &left);
        for name in [
            "contains",
            "array_position",
            "array_remove",
            "arrays_overlap",
            "contains_sequence",
            "array_intersect",
            "array_distinct",
        ] {
            let mut inputs = vec![EvaluatedArgument::Column(&left)];
            let mut types = vec![array.clone()];
            match name {
                "array_distinct" => {}
                "contains" | "array_position" | "array_remove" => {
                    inputs.push(EvaluatedArgument::Column(&probe));
                    types.push(item.clone());
                }
                _ => {
                    inputs.push(EvaluatedArgument::Column(&right));
                    types.push(array.clone());
                }
            }
            let pair = prepare(name, &types);
            for kernel in kernels(&pair) {
                assert!(!kernel.permits_selected_row_reuse(), "{name}");
                for i in 0..inputs.len() {
                    assert!(!kernel.supports_scalar_broadcast(i), "{name} position {i}");
                }
                let rows = instance(kernel)
                    .evaluate_checked(
                        Selection::all(1),
                        &inputs,
                        &EvaluationRecorder::new(false, None),
                    )
                    .unwrap();
                assert!(rows.errors().is_empty());
                let expected: ArrayRef = match name {
                    "array_position" => integers(vec![Some(1)]),
                    "array_remove" => list(probe.slice(0, 0), &[0, 0], None),
                    "array_intersect" | "array_distinct" => left.clone(),
                    _ => Arc::new(BooleanArray::from(vec![true])),
                };
                assert_eq!(rows.values().to_data(), expected.to_data(), "{name}");
            }
        }
    }
}

// Refuse during a full checkpoint in a single long row, after the selected
// algorithm has started. Do not tie the test to allocator callback counts.
pub(super) fn cancel_long_row(name: &str, inputs: &[ArrayRef], after_units: usize) {
    let types = inputs.iter().map(ty).collect::<Vec<_>>();
    let args = inputs
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    for kernel in kernels(&prepare(name, &types)) {
        let trace = EvaluationRecorder::new(false, None);
        let rows = instance(kernel.clone())
            .evaluate_checked(Selection::all(1), &args, &trace)
            .unwrap();
        assert!(rows.errors().is_empty());
        let trace = trace.snapshot();
        assert!(trace.violation.is_none());
        let mut total = 0;
        let event = trace
            .events
            .iter()
            .position(|e| {
                if let ControlEvent::Checkpoint { units } = e {
                    total += *units as usize;
                    total > after_units && *units > 1
                } else {
                    false
                }
            })
            .expect("inner loop must report progress");
        let refusal = Injection {
            position: event + 1,
            cause: KernelFailure::Cancelled,
        };
        let control = EvaluationRecorder::new(false, Some(refusal.clone()));
        let host = Arc::new(CountingAllocator::new(usize::MAX));
        let mut call =
            ScalarEvaluationInstance::instantiate_with_allocator(kernel, Some(host.clone()))
                .unwrap();
        assert_eq!(
            call.evaluate(Selection::all(1), &args, &control)
                .unwrap_err(),
            KernelFailure::Cancelled
        );
        drop(call);
        let stopped = control.snapshot();
        assert_eq!(stopped.refusal, Some(refusal));
        assert!(stopped.violation.is_none());
        assert_eq!(stopped.events, trace.events[..=event]);
        assert_eq!(host.outstanding(), 0);
    }
}

#[test]
fn long_pattern_and_colliding_map_chains_observe_cancellation() {
    let mut pattern = vec![Some(1); 128];
    pattern.push(Some(2));
    cancel_long_row(
        "contains_sequence",
        &[lists(vec![vec![Some(1); 512]]), lists(vec![pattern])],
        4096,
    );
    cancel_long_row(
        "array_distinct",
        &[list(colliding_maps(64, 6), &[0, 64], None)],
        4096,
    );
}

#[test]
fn first_flat_hit_avoids_the_work_of_the_remaining_tail() {
    let mut elements = vec![Some(1); 4096];
    elements[0] = None;
    elements[1] = Some(7);
    let input = lists(vec![elements]);
    let hit = integers(vec![Some(7)]);
    let miss = integers(vec![Some(8)]);
    let args = |value| {
        [
            EvaluatedArgument::Column(&input),
            EvaluatedArgument::Column(value),
        ]
    };
    for kernel in kernels(&prepare("contains", &[ty(&input), ty(&hit)])) {
        let trace = EvaluationRecorder::new(false, None);
        let arguments = args(&hit);
        let result = instance(kernel.clone())
            .evaluate_checked(Selection::all(1), &arguments, &trace)
            .unwrap();
        assert_eq!(
            result.values().to_data(),
            BooleanArray::from(vec![true]).to_data()
        );
        let after_hit = trace.snapshot().events.len() + 1;
        let stop = EvaluationRecorder::new(
            false,
            Some(Injection {
                position: after_hit,
                cause: KernelFailure::Cancelled,
            }),
        );
        assert_eq!(
            instance(kernel)
                .evaluate(Selection::all(1), &args(&miss), &stop)
                .unwrap_err(),
            KernelFailure::Cancelled
        );
    }
}

#[test]
fn map_comparison_scratch_preserves_host_deadline_and_refunds_each_block() {
    use novarocks_functions::{AggregateStateAllocator, opaque_memory::OpaqueAllocationHost};
    use std::{
        alloc::Layout,
        ptr::NonNull,
        sync::atomic::{AtomicUsize, Ordering},
    };

    struct Host {
        inner: CountingAllocator,
        requests: AtomicUsize,
        deny: Option<usize>,
    }
    impl AggregateStateAllocator for Host {
        fn opaque_allocation_host(&self) -> Option<&dyn OpaqueAllocationHost> {
            Some(&self.inner)
        }
        fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
            if self.deny == Some(self.requests.fetch_add(1, Ordering::Relaxed)) {
                return Err(KernelFailure::DeadlineExceeded);
            }
            self.inner.allocate(layout)
        }
        unsafe fn release(&self, block: NonNull<u8>, layout: Layout) {
            // SAFETY: every admitted block was allocated by inner with this layout.
            unsafe { self.inner.release(block, layout) }
        }
    }
    let probe = maps(
        integers(vec![Some(1), Some(2)]),
        integers(vec![Some(3), Some(4)]),
        &[0, 2],
        None,
        false,
    );
    let input = list(probe.clone(), &[0, 1], None);
    let empty = list(probe.slice(0, 0), &[0, 0], None);
    for kernel in kernels(&prepare("contains", &[ty(&input), ty(&probe)])) {
        let run = |array: &ArrayRef, deny| {
            let host = Arc::new(Host {
                inner: CountingAllocator::new(usize::MAX),
                requests: AtomicUsize::new(0),
                deny,
            });
            let mut call = ScalarEvaluationInstance::instantiate_with_allocator(
                kernel.clone(),
                Some(host.clone()),
            )
            .unwrap();
            let arguments = [array, &probe].map(EvaluatedArgument::Column);
            let result = call.evaluate_checked(
                Selection::all(1),
                &arguments,
                &EvaluationRecorder::new(false, None),
            );
            if deny.is_some() {
                assert_eq!(result.unwrap_err(), KernelFailure::DeadlineExceeded);
            } else {
                let rows = result.unwrap();
                assert!(rows.errors().is_empty());
                assert_eq!(
                    rows.values().to_data(),
                    BooleanArray::from(vec![Arc::ptr_eq(array, &input)]).to_data()
                );
            }
            drop(call);
            assert_eq!(host.inner.outstanding(), 0);
            host.requests.load(Ordering::Relaxed)
        };
        let baseline = run(&empty, None);
        let requests = run(&input, None);
        assert!(requests > baseline);
        for request in 0..requests {
            run(&input, Some(request));
        }
    }
}

mod unnest {
    use arrow_schema::DataType;
    use novarocks_functions::*;
    use std::sync::Arc;
    #[test]
    fn exact_table_binding_freezes_unnest_relation_columns() {
        let catalog =
            testkit::bundle_metadata(&[&novarocks_collection_functions::CollectionFunctions]);
        let list = DataType::List(Arc::new(arrow_schema::Field::new(
            "item",
            DataType::Int64,
            false,
        )));
        let arguments = [FunctionArgument::Value {
            value_type: FunctionValueType::from_legacy_declared_projection(list.clone(), false),
            constant: None,
        }];
        let binding = catalog
            .resolve_bound_user(
                "unnest",
                FunctionKind::Table,
                FunctionBindingRequest {
                    expected_result_type: None,
                    arguments: &arguments,
                    logical_argument_count: 1,
                },
                binding_test_control(),
            )
            .expect("UNNEST binding");
        assert_eq!(binding.function_id.as_str(), "builtin.table/unnest/v1");
        assert_eq!(binding.kind, FunctionKind::Table);
        assert_eq!(
            binding.semantics.intrinsic_row_error,
            novarocks_scalar_types::FunctionIntrinsicRowError::NoRowError
        );
        catalog
            .validate_bound(
                &binding,
                FunctionBindingRequest {
                    expected_result_type: None,
                    arguments: &arguments,
                    logical_argument_count: 1,
                },
                binding_test_control(),
            )
            .expect("exact installed table binding");
        assert_eq!(
            binding.selected.argument_types.as_ref(),
            &[FunctionArgumentType::Value(
                FunctionValueType::from_legacy_declared_projection(list, false)
            )]
        );
        assert_eq!(
            binding.selected.result_type,
            FunctionResultType::Relation(
                novarocks_scalar_types::FunctionParameterTypes::from_pure_boxed(
                    vec![FunctionValueType::new(DataType::Int64, true)].into_boxed_slice()
                )
            )
        );
    }
}

#[test]
fn union_except_and_histogram_keep_the_first_key_and_distinguish_empty_from_null() {
    let left = lists(vec![
        vec![Some(1), Some(1)],
        vec![None, Some(2), None, Some(2), Some(3)],
        vec![],
        vec![Some(3), Some(3)],
    ]);
    let right = lists(vec![
        vec![],
        vec![Some(2), Some(4), None],
        vec![None],
        vec![Some(1)],
    ]);
    let rows = [Value, Value, Value, Value];
    run(
        "array_union",
        &[left.clone(), right.clone()],
        &lists(vec![
            vec![Some(1)],
            vec![None, Some(2), Some(3), Some(4)],
            vec![None],
            vec![Some(3), Some(1)],
        ]),
        &rows,
        &[(0, 1), (1, 1)],
    );
    check(
        "array_except",
        &[left.clone(), right],
        lists(vec![
            vec![Some(1), Some(1)],
            vec![Some(3)],
            vec![],
            vec![Some(3)],
        ]),
        &rows,
    );
    check(
        "array_histogram",
        &[left],
        maps(
            integers(vec![Some(1), Some(2), Some(3), Some(3)]),
            integers(vec![Some(2), Some(2), Some(1), Some(2)]),
            &[0, 1, 3, 3, 4],
            None,
            false,
        ),
        &rows,
    );
}

#[test]
fn histogram_combines_json_canonicalization_and_variant_identity_in_one_row() {
    let columns = [
        ("j", ValueLogicalType::Json),
        ("v", ValueLogicalType::Variant),
    ];
    let fields = columns.map(|(name, logical)| {
        ValueField::new(
            name,
            FunctionValueType::try_with_logical_type(DataType::LargeBinary, true, logical)
                .unwrap()
                .value_type()
                .clone(),
            ValueTypeStorageLifetime::pure(),
        )
    });
    let a = [4, 0, 0, 0, 1, 0, 0, 4];
    let b = [4, 0, 0, 0, 1, 0, 0, 8];
    let json = ["1", "1", "2", "1.0"].map(|s| json_value::parse(s, &mut JsonInput).unwrap());
    let keys: ArrayRef = Arc::new(StructArray::new(
        vec![
            Field::new("j", DataType::LargeBinary, true),
            Field::new("v", DataType::LargeBinary, true),
        ]
        .into(),
        vec![
            Arc::new(LargeBinaryArray::from_iter_values(json.iter())),
            Arc::new(LargeBinaryArray::from(vec![a.as_slice(), &b, &a, &a])),
        ],
        None,
    ));
    let key = json_shape(ValueKind::Struct(Box::new(fields)), &keys);
    let input = list(keys.clone(), &[0, 4], None);
    let array = json_shape(ValueKind::List(key.value_type().clone()), &input);
    let args = [EvaluatedArgument::Column(&input)];
    for kernel in kernels(&prepare("array_histogram", &[array])) {
        let map_type = kernel.contract().result_type().clone();
        assert!(!kernel.permits_selected_row_reuse());
        assert!(!kernel.supports_scalar_broadcast(0));
        let output = instance(kernel)
            .evaluate_checked(
                Selection::all(1),
                &args,
                &EvaluationRecorder::new(false, None),
            )
            .unwrap();
        assert!(output.errors().is_empty());
        assert_eq!(
            output.values().to_data(),
            maps(
                keys.slice(0, 3),
                integers(vec![Some(2), Some(1), Some(1)]),
                &[0, 3],
                None,
                false
            )
            .to_data()
        );
        // Reuse the actual histogram declaration. A later representation of
        // the first key must find the count stored at its original position.
        let probe = keys.slice(3, 1);
        for lookup in kernels(&prepare("element_at", &[map_type.clone(), key.clone()])) {
            assert!(!lookup.permits_selected_row_reuse());
            let values = [output.values(), &probe].map(EvaluatedArgument::Column);
            let count = instance(lookup)
                .evaluate_checked(
                    Selection::all(1),
                    &values,
                    &EvaluationRecorder::new(false, None),
                )
                .unwrap();
            assert!(count.errors().is_empty());
            assert_eq!(count.values().to_data(), integers(vec![Some(2)]).to_data());
        }
        for (name, expected) in [
            ("map_keys", keys.slice(0, 3)),
            ("map_values", integers(vec![Some(2), Some(1), Some(1)])),
        ] {
            for projection in kernels(&prepare(name, std::slice::from_ref(&map_type))) {
                assert!(projection.permits_selected_row_reuse());
                let values = [EvaluatedArgument::Column(output.values())];
                let rows = instance(projection)
                    .evaluate_checked(
                        Selection::all(1),
                        &values,
                        &EvaluationRecorder::new(false, None),
                    )
                    .unwrap();
                assert!(rows.errors().is_empty());
                assert_eq!(
                    rows.values().to_data(),
                    list(expected.clone(), &[0, 3], None).to_data()
                );
            }
        }
    }
}

#[test]
fn expansion_shuffle_and_indexes_observe_cancellation_and_host_refusal() {
    let input = lists(vec![vec![Some(2); 4096]]);
    for name in ["array_histogram", "shuffle"] {
        cancel_long_row(name, std::slice::from_ref(&input), 1024);
    }
    let n = Arc::new(arrow_array::Int32Array::from(vec![1])) as ArrayRef;
    for name in ["combinations", "ngrams"] {
        cancel_long_row(name, &[input.clone(), n.clone()], 1024);
    }
    let arrays = [input.clone(), input];
    for name in ["array_union", "array_except"] {
        cancel_long_row(name, &arrays, 1024);
    }
    let args = arrays.each_ref().map(EvaluatedArgument::Column);
    for kernel in kernels(&prepare("array_union", &arrays.each_ref().map(ty))) {
        let host = Arc::new(CountingAllocator::new(0));
        let mut call =
            ScalarEvaluationInstance::instantiate_with_allocator(kernel, Some(host.clone()))
                .unwrap();
        assert_eq!(
            call.evaluate(
                Selection::all(1),
                &args,
                &EvaluationRecorder::new(false, None)
            )
            .unwrap_err(),
            KernelFailure::ResourceExhausted
        );
        drop(call);
        assert_eq!(host.outstanding(), 0);
    }
}
