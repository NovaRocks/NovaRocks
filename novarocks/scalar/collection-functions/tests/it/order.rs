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

use super::{
    catalogue,
    map::list,
    nullable_argument, prepare,
    relation::{cancel_long_row, check},
    resolve_exact_scalar, scalar_result,
};
use arrow_array::{
    ArrayRef, Float64Array, ListArray,
    types::{Float64Type, Int32Type, Int64Type},
};
use arrow_schema::{DataType, Field};
use novarocks_collection_functions::CollectionFunctions;
use novarocks_functions::{
    FunctionArgument, FunctionBindingError, FunctionBindingRequest, FunctionKind,
    FunctionValueType, PureKernelAbi, binding_test_control,
    testkit::{
        CallBinding, CallCase, CompileRecorder, bundle_metadata,
        scalar::ExpectedRow::{SqlNull, Value},
    },
};
use novarocks_scalar_types::{ValueKind, ValueLogicalType};

#[test]
fn natural_sort_and_comparator_have_separate_installed_abis() {
    let control = CompileRecorder::new(None);
    let overloads: Vec<_> = catalogue()
        .public_function_overloads()
        .filter(|row| row.name == "array_sort")
        .collect();
    assert_eq!(overloads.len(), 2);
    use novarocks_functions::InstallationSupport;
    for (signature, abi, support) in [
        (
            "array(T)",
            PureKernelAbi::ScalarV1,
            InstallationSupport::RegisteredScalar,
        ),
        (
            "array(T), function(T,T,integer)",
            PureKernelAbi::HigherOrderV1,
            InstallationSupport::Versioned("array-sort-comparator-profile-v1"),
        ),
    ] {
        let row = overloads
            .iter()
            .find(|row| row.argument_types == signature)
            .unwrap();
        assert_eq!(row.return_type, "array(T)");
        let installed = catalogue()
            .installed_overload_observed(row.function_id, row.kind, row.overload_id, &control)
            .unwrap();
        let entry = installed.checked_installation().unwrap();
        let identity = entry.identity();
        assert_eq!(identity.implementation.abi, abi);
        assert_eq!(entry.support(), support);
    }
    let source = FunctionValueType::new(
        DataType::List(Arc::new(Field::new_list_field(DataType::Int32, true))),
        false,
    );
    let input = FunctionArgument::Value {
        value_type: source,
        constant: None,
    };
    let catalog = catalogue().metadata();
    let candidate = catalog
        .begin_higher_order_binding(
            "array_sort",
            std::slice::from_ref(&input),
            1,
            &[2],
            &control,
        )
        .unwrap();
    assert_eq!(candidate.parameter_types().len(), 2);
    let arguments = [
        FunctionArgument::Value {
            value_type: candidate.collection_targets()[0].clone(),
            constant: None,
        },
        FunctionArgument::Lambda {
            parameter_types: candidate.parameter_types().clone(),
            result_type: FunctionValueType::new(DataType::Int32, false),
        },
    ];
    let selected = catalog
        .finish_higher_order_binding(
            &candidate,
            FunctionBindingRequest {
                arguments: &arguments,
                logical_argument_count: 2,
                expected_result_type: None,
            },
            &control,
        )
        .unwrap();
    assert_eq!(&selected.selected.overload, candidate.overload());
    assert_eq!(
        selected.admitted_execution_abi,
        Some(PureKernelAbi::HigherOrderV1)
    );
}

#[test]
fn array_ordering_binding_closes_comparator_domain() {
    use novarocks_scalar_types::{
        TemporalPrecision, TemporalType, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime,
    };

    let catalog = bundle_metadata(&[&CollectionFunctions]);
    let control = binding_test_control();
    let list = |ty| DataType::List(Arc::new(Field::new_list_field(ty, true)));
    let row = |ty| DataType::Struct(vec![Field::new("x", ty, true)].into());
    let map = DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Field::new("key", DataType::Int64, false),
                    Field::new("value", DataType::Int64, true),
                ]
                .into(),
            ),
            false,
        )),
        false,
    );
    for item in [map.clone(), row(list(map))] {
        let arguments = [nullable_argument(list(item))];
        let request = FunctionBindingRequest {
            expected_result_type: None,
            arguments: &arguments,
            logical_argument_count: 1,
        };
        for name in ["array_sort", "array_min", "array_max"] {
            assert!(
                matches!(
                    catalog.resolve_bound_user(name, FunctionKind::Scalar, request, control),
                    Err(FunctionBindingError::NoMatchingOverload)
                ),
                "{name}"
            );
        }
    }

    let mut admitted = [
        DataType::Null,
        DataType::Int8,
        DataType::Date32,
        DataType::Decimal128(38, 2),
        DataType::Decimal256(60, 2),
        DataType::FixedSizeBinary(16),
        list(row(DataType::Int64)),
        row(list(DataType::Int64)),
    ]
    .map(|item| FunctionValueType::from_legacy_declared_projection(item, true))
    .to_vec();
    let temporal = TemporalType::TimestampWithTimeZone(TemporalPrecision::PICOSECONDS);
    let storage = ValueTypeStorageLifetime::pure();
    admitted.push(
        FunctionValueType::try_from_value(
            ValueTypeRef::try_new(ValueKind::Temporal(temporal), true, storage.clone()).unwrap(),
            ValueLayout::try_new(&temporal.carrier(), storage).unwrap(),
        )
        .unwrap(),
    );
    for item in admitted {
        let storage = ValueTypeStorageLifetime::pure();
        let array = FunctionValueType::try_from_value(
            ValueTypeRef::try_new(
                ValueKind::List(item.value_type().clone()),
                true,
                storage.clone(),
            )
            .unwrap(),
            ValueLayout::try_new(&list(item.data_type().clone()), storage).unwrap(),
        )
        .unwrap();
        let arguments = [FunctionArgument::Value {
            value_type: array.clone(),
            constant: None,
        }];
        for name in ["array_sort", "array_min", "array_max"] {
            let bound = resolve_exact_scalar(&catalog, name, &arguments);
            catalog
                .validate_bound(
                    &bound,
                    FunctionBindingRequest {
                        expected_result_type: None,
                        arguments: &arguments,
                        logical_argument_count: 1,
                    },
                    control,
                )
                .unwrap();
            let expected = if name == "array_sort" { &array } else { &item };
            assert_eq!(scalar_result(&bound), expected, "{name}");
        }
    }
}

#[test]
fn natural_order_checks_nominal_children_and_preserves_unknown() {
    for name in ["array_sort", "array_min", "array_max"] {
        for logical in [
            ValueLogicalType::Physical,
            ValueLogicalType::Json,
            ValueLogicalType::Variant,
        ] {
            let leaf =
                FunctionValueType::try_with_logical_type(DataType::LargeBinary, true, logical)
                    .unwrap();
            let row = DataType::Struct(vec![leaf.try_to_field("x").unwrap()].into());
            let array = FunctionValueType::from_legacy_declared_projection(
                DataType::List(Arc::new(Field::new_list_field(row, true))),
                true,
            );
            if logical == ValueLogicalType::Physical {
                prepare(name, &[array]);
            } else {
                let args = [FunctionArgument::Value {
                    value_type: array,
                    constant: None,
                }];
                let call = CallCase::scalar(name, catalogue(), CallBinding::User(name), &args);
                assert!(matches!(
                    call.bind(&CompileRecorder::new(None)),
                    Err(FunctionBindingError::NoMatchingOverload)
                ));
            }
        }
        let unknown = FunctionValueType::new(
            DataType::List(Arc::new(Field::new_list_field(DataType::Null, true))),
            true,
        );
        prepare(name, &[unknown]);
    }
}

#[test]
fn sort_and_extrema_preserve_directional_inner_nulls() {
    let nested = |values| -> ArrayRef {
        Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(values))
    };
    let one = Some([Some(1), Some(1)]);
    let two = Some([Some(1), Some(2)]);
    let null = Some([Some(1), None]);
    let offsets = [0, 3, 4, 4, 7, 10];
    let input = [list(
        nested(vec![null, two, one, None, one, null, two, two, one, null]),
        &offsets,
        None,
    )];
    check(
        "array_sort",
        &input,
        list(
            nested(vec![one, two, null, None, one, two, null, one, two, null]),
            &offsets,
            None,
        ),
        &[Value, Value, Value, Value, Value],
    );
    for (name, winner) in [("array_min", one), ("array_max", two)] {
        check(
            name,
            &input,
            nested(vec![winner, None, None, winner, winner]),
            &[Value, SqlNull, SqlNull, Value, Value],
        );
    }
}

#[test]
fn sort_is_stable_on_zero_nan_and_null_and_both_extrema_prefer_ordered_values() {
    let first = Some(f64::from_bits(0x7ff8_0000_0000_0001));
    let other = Some(f64::from_bits(0x7ff8_0000_0000_0002));
    let neg = Some(-0.0);
    let pos = Some(0.0);
    let one = Some(1.0);
    let floats = |values| -> ArrayRef {
        Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>(values))
    };
    let input = [floats(vec![
        Some(vec![first, neg, None, pos, one, other, None]),
        Some(vec![first, neg, pos, one]),
        Some(vec![]),
        Some(vec![first, other]),
        Some(vec![neg, pos]),
        None,
    ])];
    let expected = floats(vec![
        Some(vec![neg, pos, one, first, other, None, None]),
        Some(vec![neg, pos, one, first]),
        Some(vec![]),
        Some(vec![first, other]),
        Some(vec![neg, pos]),
        None,
    ]);
    check(
        "array_sort",
        &input,
        expected,
        &[Value, Value, Value, Value, Value, SqlNull],
    );
    for (name, winner) in [("array_min", neg), ("array_max", one)] {
        check(
            name,
            &input,
            Arc::new(Float64Array::from(vec![
                None, winner, None, first, neg, None,
            ])),
            &[SqlNull, Value, SqlNull, Value, Value, SqlNull],
        );
    }
}

#[test]
fn single_long_sort_can_be_cancelled_during_the_merge() {
    let input = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>([Some(
        (0..4096).rev().map(Some),
    )]));
    cancel_long_row("array_sort", &[input], 16384);
}
