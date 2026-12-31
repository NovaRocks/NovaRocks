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

use OperatorFunction::*;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, LargeBinaryArray, ListArray, MapArray,
    StructArray,
    types::{Int8Type, Int64Type},
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field};
use novarocks_failure_types::kernel_reason::MAP_KEY_INDETERMINATE;
use novarocks_functions::{
    DataFailureReason, EvaluatedArgument, FunctionArgumentType, FunctionIntrinsicRowError,
    FunctionValueType, ScalarEvaluationInstance, Selection,
    testkit::{
        CallBinding, CallCase, CountingAllocator, EvaluationRecorder,
        scalar::{ExpectedRow, ScalarCase, check_scalar},
    },
};
use novarocks_scalar_types::{OperatorFunction, ValueLogicalType};

fn predicate(
    op: OperatorFunction,
    types: [FunctionValueType; 2],
    columns: [&ArrayRef; 2],
    expected: &[Option<bool>],
    nullable: bool,
) {
    let arguments = types.clone().map(super::value);
    let call = CallCase::scalar(
        op.catalog_name(),
        super::installed_catalogue(),
        CallBinding::Operator(op),
        &arguments,
    );
    let kernel = super::prepare(&call);
    let selected = kernel.contract().selected();
    assert_eq!(op.comparison_overload().as_ref(), Some(&selected.overload));
    assert_eq!(
        kernel.contract().selected().argument_types.as_ref(),
        types.map(FunctionArgumentType::Value)
    );
    assert_eq!(
        kernel.contract().effects().own_row_error,
        FunctionIntrinsicRowError::NoRowError
    );
    let values: ArrayRef = Arc::new(BooleanArray::from(expected.to_vec()));
    let rows: Vec<_> = expected
        .iter()
        .map(|v| {
            if v.is_some() {
                ExpectedRow::Value
            } else {
                ExpectedRow::SqlNull
            }
        })
        .collect();
    check_scalar(&ScalarCase::new(
        call,
        rows.len(),
        &columns.map(EvaluatedArgument::Column),
        &FunctionValueType::new(DataType::Boolean, nullable),
        Some(&values),
        &rows,
    ))
    .unwrap();
}

#[test]
fn binary_identity_compares_canonical_bytes_and_whole_nulls() {
    use arrow_array::BinaryArray;
    let left: ArrayRef = Arc::new(BinaryArray::from(vec![
        Some(&b"a"[..]),
        None,
        None,
        Some(&b"b"[..]),
    ]));
    let right: ArrayRef = Arc::new(BinaryArray::from(vec![
        Some(&b"a"[..]),
        Some(&b"b"[..]),
        None,
        Some(&b"a"[..]),
    ]));
    let ty = FunctionValueType::new(DataType::Binary, true);
    predicate(
        Identical,
        [ty.clone(), ty],
        [&left, &right],
        &[Some(true), Some(false), Some(true), Some(false)],
        false,
    );
}

#[test]
fn float_predicates_keep_ieee_comparison_and_identity_separate() {
    let left: ArrayRef = Arc::new(Float64Array::from(vec![
        Some(f64::NAN),
        Some(-0.0),
        Some(1.0),
        Some(4.0),
        None,
        None,
        Some(f64::NAN),
    ]));
    let right: ArrayRef = Arc::new(Float64Array::from(vec![
        Some(f64::from_bits(0x7ff8_0000_0000_0042)),
        Some(0.0),
        Some(3.0),
        Some(2.0),
        None,
        Some(0.0),
        Some(1.0),
    ]));
    let (t, f, n) = (Some(true), Some(false), None);
    for (operator, expected, nullable) in [
        (Equal, [f, t, f, f, n, n, f], true),
        (NotEqual, [t, f, t, t, n, n, t], true),
        (LessThan, [f, f, t, f, n, n, f], true),
        (LessThanOrEqual, [f, t, t, f, n, n, f], true),
        (GreaterThan, [f, f, f, t, n, n, f], true),
        (GreaterThanOrEqual, [f, t, f, t, n, n, f], true),
        (Identical, [t, t, f, f, t, f, f], false),
        (Distinct, [f, f, t, t, f, t, t], false),
    ] {
        let ty = FunctionValueType::new(DataType::Float64, true);
        predicate(
            operator,
            [ty.clone(), ty],
            [&left, &right],
            &expected,
            nullable,
        );
    }
}

#[test]
fn signed_integer_array_widths_are_preserved_and_only_boolean_values_invert() {
    let narrow: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int8Type, _, _>(
        [
            [Some(-1), Some(1)],
            [None, Some(2)],
            [None, Some(3)],
            [Some(0), Some(1)],
            [Some(-1), Some(1)],
        ]
        .map(Some),
    ));
    let wide: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(
        [
            [Some(-1), Some(1)],
            [None, Some(2)],
            [None, Some(9)],
            [Some(256), Some(1)],
            [Some(-1), Some(1)],
        ]
        .map(Some),
    ));
    for columns in [[&narrow, &wide], [&wide, &narrow]] {
        let types = columns.map(|array| FunctionValueType::new(array.data_type().clone(), false));
        predicate(
            Equal,
            types.clone(),
            columns,
            &[Some(true), None, Some(false), Some(false), Some(true)],
            true,
        );
        predicate(
            NotEqual,
            types,
            columns,
            &[Some(false), None, Some(true), Some(true), Some(false)],
            true,
        );
    }
}

#[test]
fn row_predicates_keep_null_fields_distinct_from_null_safe_identity() {
    let row = |values| -> ArrayRef {
        Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("id", DataType::Int64, true)),
            Arc::new(Int64Array::from(values)) as ArrayRef,
        )]))
    };
    let left = row(vec![Some(5), None, Some(2), None, Some(1)]);
    let right = row(vec![Some(5), None, Some(3), Some(1), Some(1)]);
    let ty = FunctionValueType::new(left.data_type().clone(), false);
    let types = [ty.clone(), ty];
    predicate(
        Identical,
        types.clone(),
        [&left, &right],
        &[Some(true), Some(true), Some(false), Some(false), Some(true)],
        false,
    );
    predicate(
        Equal,
        types.clone(),
        [&left, &right],
        &[Some(true), None, Some(false), None, Some(true)],
        true,
    );
    let (t, f) = (Some(true), Some(false));
    for (op, expected) in [
        (LessThan, [f, None, t, None, f]),
        (LessThanOrEqual, [t, None, t, None, t]),
        (GreaterThan, [f, None, f, None, f]),
        (GreaterThanOrEqual, [t, None, f, None, t]),
    ] {
        predicate(op, types.clone(), [&left, &right], &expected, true);
    }
}

#[test]
fn json_key_preparation_is_not_reusable_and_variant_keeps_its_domain() {
    for (logical, first, second) in [
        (
            ValueLogicalType::Json,
            b"\x02\x20".as_slice(),
            b"\x02\x4A\x01\x00\x00\x00".as_slice(),
        ),
        (
            ValueLogicalType::Variant,
            [4, 0, 0, 0, 1, 0, 0, 0].as_slice(),
            [5, 0, 0, 0, 1, 0, 0, 12, 0].as_slice(),
        ),
    ] {
        let ty =
            FunctionValueType::try_with_logical_type(DataType::LargeBinary, true, logical).unwrap();
        let types = [ty.clone(), ty];
        let left: ArrayRef = Arc::new(LargeBinaryArray::from(vec![
            Some(first),
            Some(second),
            None,
            Some(first),
            Some(first),
        ]));
        let right: ArrayRef = Arc::new(LargeBinaryArray::from(vec![
            Some(first),
            Some(first),
            None,
            Some(second),
            Some(first),
        ]));
        predicate(
            Equal,
            types.clone(),
            [&left, &right],
            &[Some(true), Some(false), None, Some(false), Some(true)],
            true,
        );
        predicate(
            Identical,
            types.clone(),
            [&left, &right],
            &[Some(true), Some(false), Some(true), Some(false), Some(true)],
            false,
        );
        let arguments = types.map(super::value);
        let kernel = super::prepare(&CallCase::scalar(
            Equal.catalog_name(),
            super::installed_catalogue(),
            CallBinding::Operator(Equal),
            &arguments,
        ));
        if logical == ValueLogicalType::Json {
            assert!(!kernel.permits_selected_row_reuse());
        }
        assert!(ScalarEvaluationInstance::instantiate_with_allocator(kernel, None).is_err());
    }
}

fn maps(keys: [Option<i64>; 10], values: [i64; 10]) -> ArrayRef {
    let keys: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(
        keys.map(|key| Some([key])),
    ));
    let fields = vec![
        Field::new("key", keys.data_type().clone(), false),
        Field::new("value", DataType::Int64, false),
    ];
    let entries = StructArray::new(
        fields.into(),
        vec![keys, Arc::new(Int64Array::from(values.to_vec()))],
        None,
    );
    Arc::new(MapArray::new(
        Arc::new(Field::new("entries", entries.data_type().clone(), false)),
        OffsetBuffer::new(vec![0, 2, 4, 6, 8, 10].into()),
        entries,
        None,
        false,
    ))
}

#[test]
fn indeterminate_map_keys_are_row_errors_unless_a_mismatch_decides_equality() {
    let (z, o) = (Some(0), Some(1));
    let left = maps(
        [z, o, None, o, None, o, None, o, z, o],
        [10, 11, 10, 11, 10, 11, 10, 11, 10, 11],
    );
    let right = maps(
        [o, z, o, None, o, None, o, None, o, z],
        [11, 10, 11, 10, 99, 10, 11, 10, 11, 10],
    );
    let ty = FunctionValueType::new(left.data_type().clone(), false);
    let arguments = [super::value(ty.clone()), super::value(ty)];
    let inputs = [&left, &right].map(EvaluatedArgument::Column);
    let error = ExpectedRow::RowError {
        reason: DataFailureReason::Domain(MAP_KEY_INDETERMINATE),
        message: "Map key comparison is indeterminate",
        public_diagnostic: None,
    };
    for (operator, yes) in [(Equal, true), (NotEqual, false)] {
        let call = CallCase::scalar(
            operator.catalog_name(),
            super::installed_catalogue(),
            CallBinding::Operator(operator),
            &arguments,
        );
        let kernel = super::prepare(&call);
        assert_eq!(
            kernel.contract().effects().own_row_error,
            FunctionIntrinsicRowError::MayRaise
        );
        let expected: ArrayRef = Arc::new(BooleanArray::from(vec![
            Some(yes),
            None,
            Some(!yes),
            None,
            Some(yes),
        ]));
        check_scalar(&ScalarCase::new(
            call,
            5,
            &inputs,
            &FunctionValueType::new(DataType::Boolean, false),
            Some(&expected),
            &[
                ExpectedRow::Value,
                error.clone(),
                ExpectedRow::Value,
                error.clone(),
                ExpectedRow::Value,
            ],
        ))
        .unwrap();
        let host = Arc::new(CountingAllocator::new(usize::MAX));
        let mut instance =
            ScalarEvaluationInstance::instantiate_with_allocator(kernel, Some(host.clone()))
                .unwrap();
        let retained = host.outstanding();
        for _ in 0..2 {
            let result = instance
                .evaluate(
                    Selection::try_sparse(5, &[2, 3, 4]).unwrap(),
                    &inputs,
                    &EvaluationRecorder::new(false, None),
                )
                .unwrap();
            assert_eq!(result.errors().len(), 1);
            assert_eq!(result.errors()[0].selected_ordinal(), 1);
            drop(result);
            assert_eq!(host.outstanding(), retained);
        }
        drop(instance);
        assert_eq!(host.outstanding(), 0);
    }
}

#[test]
fn array_of_json_uses_its_nested_domain_and_keeps_key_failures_fatal() {
    use novarocks_scalar_types::{ValueKind, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime};
    let storage = ValueTypeStorageLifetime::pure();
    let json = ValueTypeRef::try_new(
        ValueKind::Nominal(ValueLogicalType::Json),
        true,
        storage.clone(),
    )
    .unwrap();
    let semantics = ValueTypeRef::try_new(ValueKind::List(json), false, storage.clone()).unwrap();
    let layout = ValueLayout::try_new(
        &DataType::List(Arc::new(Field::new("item", DataType::LargeBinary, true))),
        storage,
    )
    .unwrap();
    let ty = FunctionValueType::try_from_value(semantics, layout).unwrap();
    let DataType::List(field) = ty.data_type() else {
        panic!("expected JSON list")
    };
    let list = |bytes: &[u8]| -> ArrayRef {
        let values = LargeBinaryArray::from(vec![bytes, b"\x02\x20".as_slice()]);
        Arc::new(ListArray::new(
            field.clone(),
            OffsetBuffer::new(vec![0, 1, 2].into()),
            Arc::new(values),
            None,
        ))
    };
    let args = [super::value(ty.clone()), super::value(ty.clone())];
    let kernel = super::prepare(&CallCase::scalar(
        Equal.catalog_name(),
        super::installed_catalogue(),
        CallBinding::Operator(Equal),
        &args,
    ));
    assert!(!kernel.permits_selected_row_reuse());
    let valid = list(b"\x02\x20");
    let other = list(b"not json");
    let inputs = [&other, &valid].map(EvaluatedArgument::Column);
    let host = Arc::new(CountingAllocator::new(usize::MAX));
    let mut instance =
        ScalarEvaluationInstance::instantiate_with_allocator(kernel, Some(host.clone())).unwrap();
    let control = EvaluationRecorder::new(false, None);
    let output = instance
        .evaluate(Selection::try_sparse(2, &[1]).unwrap(), &inputs, &control)
        .unwrap();
    assert!(output.errors().is_empty());
    assert_eq!(
        output.values().to_data(),
        BooleanArray::from(vec![true]).to_data()
    );
    drop(output);
    assert!(
        instance
            .evaluate(Selection::all(2), &inputs, &control)
            .is_err()
    );
    assert!(matches!(
        instance.evaluate(Selection::all(2), &inputs, &control),
        Err(novarocks_functions::KernelFailure::InstanceFailed)
    ));
    drop(instance);
    assert_eq!(host.outstanding(), 0);
}

#[test]
fn nullable_array_order_uses_prefix_length_only_after_a_known_equal_prefix() {
    let array = |values| -> ArrayRef {
        Arc::new(ListArray::from_iter_primitive::<
            arrow_array::types::Float64Type,
            _,
            _,
        >(values))
    };
    let left = array([
        Some(vec![]),
        Some(vec![Some(1.0), None]),
        Some(vec![None, Some(1.0)]),
        Some(vec![Some(f64::NAN)]),
        Some(vec![Some(-0.0)]),
        Some(vec![Some(1.0), Some(2.0)]),
        None,
    ]);
    let right = array([
        Some(vec![None]),
        Some(vec![Some(2.0), None]),
        Some(vec![None, Some(2.0)]),
        Some(vec![Some(f64::from_bits(0xfff8_0000_0000_0002))]),
        Some(vec![Some(0.0)]),
        Some(vec![Some(1.0)]),
        Some(vec![]),
    ]);
    let ty = FunctionValueType::new(left.data_type().clone(), true);
    let (t, f, n) = (Some(true), Some(false), None);
    for (op, expected) in [
        (LessThan, [t, t, n, f, f, f, n]),
        (LessThanOrEqual, [t, t, n, f, t, f, n]),
        (GreaterThan, [f, f, n, f, f, t, n]),
        (GreaterThanOrEqual, [f, f, n, f, t, t, n]),
        (Equal, [f, f, f, f, t, f, n]),
        (Identical, [f, f, f, t, t, f, f]),
    ] {
        predicate(
            op,
            [ty.clone(), ty.clone()],
            [&left, &right],
            &expected,
            op != Identical,
        );
    }
}
