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
    Array, ArrayRef, Float64Array, Int32Array, ListArray, MapArray, NullArray, StructArray,
    new_null_array,
    types::{Float64Type, Int32Type},
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field};
use novarocks_functions::testkit::checked_evaluation::CheckedScalar;
use novarocks_functions::{
    DataFailureReason, EvaluatedArgument, FunctionArgument, FunctionArgumentType,
    FunctionBindingError, FunctionIntrinsicRowError, FunctionValueType, KernelFailure,
    PreparedScalarKernel, ScalarEvaluationInstance, Selection,
    authoring::{
        ArgumentControl, FunctionNullBehavior, row::kernel_reason::INVALID_FUNCTION_ARGUMENT,
    },
    testkit::{
        CallBinding, CallCase, CompileRecorder, CountingAllocator, EvaluationRecorder,
        scalar::{ExpectedRow, ScalarCase, check_scalar},
    },
};
use novarocks_scalar_types::ValueLogicalType;

use super::{catalogue, kernels, prepare};

pub(super) fn maps(
    keys: ArrayRef,
    values: ArrayRef,
    offsets: &[i32],
    valid: Option<Vec<bool>>,
    sorted: bool,
) -> ArrayRef {
    let entries = StructArray::from(vec![
        (
            Arc::new(Field::new("key", keys.data_type().clone(), false)),
            keys,
        ),
        (
            Arc::new(Field::new("value", values.data_type().clone(), true)),
            values,
        ),
    ]);
    Arc::new(MapArray::new(
        Arc::new(Field::new("entries", entries.data_type().clone(), false)),
        OffsetBuffer::new(offsets.to_vec().into()),
        entries,
        valid.map(NullBuffer::from),
        sorted,
    ))
}

pub(super) fn list(values: ArrayRef, offsets: &[i32], valid: Option<Vec<bool>>) -> ArrayRef {
    Arc::new(ListArray::new(
        Arc::new(Field::new_list_field(values.data_type().clone(), true)),
        OffsetBuffer::new(offsets.to_vec().into()),
        values,
        valid.map(NullBuffer::from),
    ))
}

pub(super) fn instance(kernel: Arc<dyn PreparedScalarKernel>) -> ScalarEvaluationInstance {
    ScalarEvaluationInstance::instantiate_with_allocator(
        kernel,
        Some(Arc::new(CountingAllocator::new(usize::MAX))),
    )
    .unwrap()
}

pub(super) fn check(name: &str, inputs: &[ArrayRef], expected: ArrayRef, rows: &[ExpectedRow<'_>]) {
    let arguments = inputs
        .iter()
        .map(|input| FunctionArgument::Value {
            value_type: FunctionValueType::new(input.data_type().clone(), true),
            constant: None,
        })
        .collect::<Vec<_>>();
    let values = inputs
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    let call = CallCase::scalar(name, catalogue(), CallBinding::User(name), &arguments);
    let result = FunctionValueType::new(expected.data_type().clone(), !inputs.is_empty());
    let mut case = ScalarCase::new(call, rows.len(), &values, &result, Some(&expected), rows);
    let broadcast = (0..inputs.len()).map(|i| (i, 0)).collect::<Vec<_>>();
    case.broadcast_sources = &broadcast;
    let report = check_scalar(&case).unwrap();
    let effects = report.pair.call_effects();
    assert_eq!(effects.null_behavior, FunctionNullBehavior::Strict);
    assert_eq!(effects.argument_control, ArgumentControl::OrderedNull);
    assert_eq!(
        effects.own_row_error,
        if name == "map_concat" {
            FunctionIntrinsicRowError::NoRowError
        } else {
            FunctionIntrinsicRowError::MayRaise
        }
    );
    for kernel in kernels(&report.pair) {
        assert!(kernel.permits_selected_row_reuse());
        for position in 0..inputs.len() {
            assert!(kernel.supports_scalar_broadcast(position));
        }
    }
}

#[test]
fn empty_map_is_a_required_value_with_unknown_children() {
    let column = Arc::new(NullArray::new(0));
    let expected = maps(column.clone(), column, &[0; 5], None, false);
    check("map", &[], expected, &vec![ExpectedRow::Value; 4]);
}

#[test]
fn map_validates_length_then_identity_and_preserves_input_order_and_nulls() {
    let keys = Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>([
        Some(vec![Some(f64::NAN), Some(-0.0)]),
        Some(vec![Some(f64::NAN), Some(-f64::NAN)]),
        Some(vec![Some(-0.0), Some(0.0)]),
        Some(vec![None, Some(1.0)]),
        Some(vec![None]),
        None,
        Some(vec![]),
        Some(vec![Some(2.0), Some(1.0)]),
    ]));
    let values = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>([
        Some(vec![Some(10), None]),
        Some(vec![Some(1), Some(2)]),
        Some(vec![Some(1), Some(2)]),
        Some(vec![Some(1), Some(2)]),
        Some(vec![]),
        Some(vec![Some(1)]),
        Some(vec![]),
        Some(vec![Some(20), Some(30)]),
    ]));
    let expected = maps(
        Arc::new(Float64Array::from(vec![f64::NAN, -0.0, 2.0, 1.0])),
        Arc::new(Int32Array::from(vec![Some(10), None, Some(20), Some(30)])),
        &[0, 2, 2, 2, 2, 2, 2, 2, 4],
        Some(vec![true, false, false, false, false, false, true, true]),
        false,
    );
    let error = |message| ExpectedRow::RowError {
        reason: DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
        message,
        public_diagnostic: None,
    };
    check(
        "map",
        &[keys, values],
        expected,
        &[
            ExpectedRow::Value,
            error("Duplicate map keys are not allowed"),
            error("Duplicate map keys are not allowed"),
            error("map key cannot be null"),
            error("Key and value arrays must be the same length"),
            ExpectedRow::SqlNull,
            ExpectedRow::Value,
            ExpectedRow::Value,
        ],
    );
}

#[test]
fn composite_keys_report_the_first_problem_in_selected_order() {
    let inner = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>([
        Some(vec![Some(9)]),
        Some(vec![None]),
        None,
        Some(vec![Some(1)]),
        Some(vec![Some(1)]),
        Some(vec![None]),
        Some(vec![Some(1)]),
    ]));
    let keys = list(inner, &[0, 1, 3, 6, 7], None);
    let values = list(
        Arc::new(Int32Array::from_iter_values(0..7)),
        &[0, 1, 3, 6, 7],
        None,
    );
    let types =
        [&keys, &values].map(|input| FunctionValueType::new(input.data_type().clone(), false));
    let args = [&keys, &values].map(EvaluatedArgument::Column);
    for kernel in kernels(&prepare("map", &types)) {
        assert!(!kernel.contract().result_type().nullable());
        let rows = instance(kernel)
            .evaluate_checked(
                Selection::try_sparse(4, &[1, 2, 3]).unwrap(),
                &args,
                &EvaluationRecorder::new(false, None),
            )
            .unwrap();
        assert_eq!(
            rows.errors()
                .iter()
                .map(|e| (e.selected_ordinal(), e.message()))
                .collect::<Vec<_>>(),
            [
                (0, "map key cannot be indeterminate"),
                (1, "Duplicate map keys are not allowed"),
            ]
        );
        let output = rows.values().as_any().downcast_ref::<MapArray>().unwrap();
        assert_eq!(output.value_offsets(), &[0, 0, 0, 1]);
        assert!(output.is_null(0) && output.is_null(1) && output.is_valid(2));
    }
}

#[test]
fn constructor_does_not_expand_the_sealed_key_domain() {
    for logical in [ValueLogicalType::Json, ValueLogicalType::Variant] {
        let item =
            FunctionValueType::try_with_logical_type(DataType::LargeBinary, true, logical).unwrap();
        let keys = FunctionValueType::from_legacy_declared_projection(
            DataType::List(Arc::new(item.try_to_field("item").unwrap())),
            false,
        );
        assert_eq!(keys.child_at(0).unwrap(), item);
        let values = FunctionValueType::new(
            DataType::List(Arc::new(Field::new_list_field(DataType::Int32, true))),
            false,
        );
        let args = [keys, values].map(|value_type| FunctionArgument::Value {
            value_type,
            constant: None,
        });
        let call = CallCase::scalar("map", catalogue(), CallBinding::User("map"), &args);
        assert!(matches!(
            call.bind(&CompileRecorder::new(None)),
            Err(FunctionBindingError::NoMatchingOverload)
        ));
    }
}

#[test]
fn map_concat_replaces_the_pair_at_its_first_position_and_resets_each_row() {
    let two = |keys: [f64; 2], values: [Option<i32>; 2]| {
        maps(
            Arc::new(Float64Array::from(keys.repeat(4))),
            Arc::new(Int32Array::from(values.repeat(4))),
            &[0, 2, 4, 6, 8],
            None,
            false,
        )
    };
    let first = two([1., -0.], [Some(10), Some(20)]);
    let second = two([0., 3.], [Some(25), Some(30)]);
    let third = two([0., 1.], [None, Some(11)]);
    let expected = maps(
        Arc::new(Float64Array::from([1., 0., 3.].repeat(4))),
        Arc::new(Int32Array::from([Some(11), None, Some(30)].repeat(4))),
        &[0, 3, 6, 9, 12],
        None,
        false,
    );
    check(
        "map_concat",
        &[first, second, third],
        expected,
        &vec![ExpectedRow::Value; 4],
    );
}

#[test]
fn map_concat_direct_nullable_roots_in_both_positions_still_validate_all_arguments() {
    let input: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>([Some(
        vec![Some(1)],
    )]));
    let ty = FunctionValueType::new(input.data_type().clone(), true);
    let args = [EvaluatedArgument::Column(&input); 2];
    for constructor in kernels(&prepare("map", &[ty.clone(), ty])) {
        let rows = instance(constructor)
            .evaluate_checked(
                Selection::all(1),
                &args,
                &EvaluationRecorder::new(false, None),
            )
            .unwrap();
        assert!(rows.errors().is_empty());
        let map = rows.values();
        let missing = new_null_array(map.data_type(), 1);
        let nullable = FunctionValueType::new(map.data_type().clone(), true);
        let required = nullable.with_nullable(false).unwrap();
        for inputs in [[map, &missing], [&missing, map]] {
            let args = inputs.map(EvaluatedArgument::Column);
            for kernel in kernels(&prepare(
                "map_concat",
                &[nullable.clone(), nullable.clone()],
            )) {
                let output = instance(kernel)
                    .evaluate_checked(
                        Selection::all(1),
                        &args,
                        &EvaluationRecorder::new(false, None),
                    )
                    .unwrap();
                assert!(output.errors().is_empty() && output.values().is_null(0));
            }
        }
        for types in [[nullable.clone(), required.clone()], [required, nullable]] {
            let pair = prepare("map_concat", &types);
            assert_eq!(
                pair.bound().selected.argument_types.as_ref(),
                &types.map(FunctionArgumentType::Value)
            );
            let args = [EvaluatedArgument::Column(&missing); 2];
            for kernel in kernels(&pair) {
                assert!(matches!(
                    instance(kernel).evaluate(
                        Selection::all(1),
                        &args,
                        &EvaluationRecorder::new(false, None)
                    ),
                    Err(KernelFailure::InvalidProgram(_))
                ));
            }
        }
    }
}

#[test]
fn entries_group_by_position_and_distinguish_null_entries_keys_and_values() {
    use super::structure::invalid;
    use ExpectedRow::{SqlNull, Value};
    let keys = Int32Array::from(vec![
        Some(3),
        Some(1),
        Some(3),
        Some(4),
        Some(4),
        None,
        Some(7),
        Some(8),
        Some(9),
    ]);
    let values = arrow_array::Int64Array::from(vec![
        Some(30),
        Some(10),
        None,
        Some(40),
        Some(41),
        None,
        None,
        Some(80),
        Some(90),
    ]);
    let rows = StructArray::new(
        vec![
            Field::new("id", DataType::Int32, true),
            Field::new("value", DataType::Int64, true),
        ]
        .into(),
        vec![Arc::new(keys), Arc::new(values)],
        Some(NullBuffer::from(vec![
            true, true, true, true, true, false, true, true, true,
        ])),
    );
    let input = list(
        Arc::new(rows),
        &[0, 3, 6, 7, 7, 7, 9],
        Some(vec![true, true, true, true, false, true]),
    );
    let ints = |v: Vec<i32>| -> ArrayRef { Arc::new(Int32Array::from(v)) };
    let longs = |v: Vec<Option<i64>>| -> ArrayRef { Arc::new(arrow_array::Int64Array::from(v)) };
    check(
        "map_from_entries",
        std::slice::from_ref(&input),
        maps(
            ints(vec![7, 8, 9]),
            longs(vec![None, Some(80), Some(90)]),
            &[0, 0, 0, 1, 1, 1, 3],
            Some(vec![false, false, true, true, false, true]),
            false,
        ),
        &[
            invalid("Duplicate map keys are not allowed"),
            invalid("map entry cannot be null"),
            Value,
            Value,
            SqlNull,
            Value,
        ],
    );
    check(
        "multimap_from_entries",
        &[input],
        maps(
            ints(vec![3, 1, 7, 8, 9]),
            list(
                longs(vec![Some(30), None, Some(10), None, Some(80), Some(90)]),
                &[0, 2, 3, 4, 5, 6],
                None,
            ),
            &[0, 2, 2, 3, 3, 3, 5],
            Some(vec![true, false, true, true, false, true]),
            false,
        ),
        &[
            Value,
            invalid("map entry cannot be null"),
            Value,
            Value,
            SqlNull,
            Value,
        ],
    );
}
