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
    Array, ArrayRef, Float64Array, Int64Array, ListArray, NullArray, StructArray, types::Int64Type,
};
use arrow_schema::{DataType, Field, TimeUnit};
use novarocks_functions::{
    ConstantPolicy, ConstantPool, EvaluatedArgument, FunctionArgument, FunctionArgumentType,
    FunctionIntrinsicRowError, FunctionValueType, SelectedValues, Selection,
    authoring::{ArgumentControl, FunctionNullBehavior},
    testkit::{
        CallBinding, CallCase, CompileRecorder,
        scalar::{ExpectedRow, ScalarCase, check_scalar},
    },
};
use novarocks_scalar_types::{CompilePhase, ValueLogicalType};

fn call<'a>(name: &'a str, arguments: &'a [FunctionArgument]) -> CallCase<'a> {
    CallCase::scalar(
        name,
        super::installed_catalogue(),
        CallBinding::User(name),
        arguments,
    )
}

#[test]
fn exact_profiles_preserve_declarations_and_require_eager_demand() {
    let profiles = [
        DataType::Boolean,
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::Float32,
        DataType::Float64,
        DataType::Utf8View,
        DataType::BinaryView,
        DataType::Date32,
        DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
        DataType::Struct(vec![Field::new("item", DataType::Int64, true)].into()),
        DataType::Decimal128(9, 0),
        DataType::Timestamp(TimeUnit::Second, None),
        DataType::Timestamp(TimeUnit::Millisecond, None),
        DataType::Timestamp(TimeUnit::Microsecond, None),
        DataType::Timestamp(TimeUnit::Nanosecond, None),
        DataType::Timestamp(TimeUnit::Second, Some("+02:00".into())),
        DataType::Timestamp(TimeUnit::Nanosecond, Some("+02:00".into())),
    ];
    for name in ["least", "greatest"] {
        for profile in &profiles {
            for nullable in [false, true] {
                let ty =
                    FunctionValueType::from_legacy_declared_projection(profile.clone(), nullable);
                let arguments = [super::value(ty.clone()), super::value(ty)];
                let kernel = super::prepare(&call(name, &arguments));
                let contract = kernel.contract();
                assert_eq!(contract.result_type().data_type(), profile);
                assert_eq!(contract.result_type().nullable(), nullable);
                assert_eq!(
                    contract.effects().null_behavior,
                    FunctionNullBehavior::CalledOnNull
                );
                assert_eq!(
                    contract.effects().argument_control,
                    ArgumentControl::OrderedNull
                );
                assert_eq!(
                    contract.effects().own_row_error,
                    FunctionIntrinsicRowError::NoRowError
                );
            }
        }
    }
}

#[test]
fn common_type_keeps_source_nullability_and_decimal_scale() {
    for name in ["least", "greatest"] {
        for (left, right) in [
            (DataType::Int8, DataType::Int64),
            (DataType::Decimal128(38, 0), DataType::Decimal128(38, 1)),
        ] {
            let arguments = [
                super::value(FunctionValueType::new(left, true)),
                super::value(FunctionValueType::new(right.clone(), false)),
            ];
            let bound = call(name, &arguments)
                .bind(&CompileRecorder::new(None))
                .unwrap();
            let result = FunctionValueType::new(right.clone(), true);
            let converted = [
                super::value(result.clone()),
                super::value(FunctionValueType::new(right.clone(), false)),
            ];
            let kernel = super::prepare(&call(name, &converted));
            assert_eq!(
                bound.selected.argument_types,
                kernel.contract().selected().argument_types
            );
            assert_eq!(
                bound.selected.result_type,
                kernel.contract().selected().result_type
            );
            assert_eq!(kernel.contract().result_type(), &result);
            assert_eq!(
                kernel.contract().selected().argument_types.as_ref(),
                [
                    FunctionArgumentType::Value(result),
                    FunctionArgumentType::Value(FunctionValueType::new(right, false))
                ]
            );
        }
    }
}

#[test]
fn reject_empty_calls_maps_json_and_invalid_time_zones() {
    let fields = vec![
        Field::new("key", DataType::Int64, false),
        Field::new("value", DataType::Utf8, true),
    ];
    let map = FunctionValueType::new(
        DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(fields.into()),
                false,
            )),
            false,
        ),
        true,
    );
    let json = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Json,
    )
    .unwrap();
    let text = FunctionValueType::new(DataType::Utf8, true);
    let invalid = FunctionValueType::new(
        DataType::Timestamp(TimeUnit::Microsecond, Some("invalid/zone".into())),
        true,
    );
    for name in ["least", "greatest"] {
        let control = CompileRecorder::new(None);
        assert!(call(name, &[]).bind(&control).is_err());
        for types in [
            [map.clone(), map.clone()],
            [json.clone(), json.clone()],
            [text.clone(), json.clone()],
            [json.clone(), text.clone()],
            [invalid.clone(), invalid.clone()],
        ] {
            let args = types.clone().map(super::value);
            assert!(
                call(name, &args).bind(&control).is_err(),
                "{name} accepted {types:?}"
            );
        }
    }
}

#[test]
fn unknown_and_single_argument_keep_the_declared_result() {
    for name in ["least", "greatest"] {
        let unknown = FunctionValueType::new(DataType::Null, true);
        let nulls: ArrayRef = Arc::new(NullArray::new(5));
        let args = [super::value(unknown.clone()), super::value(unknown.clone())];
        check_scalar(&ScalarCase::new(
            call(name, &args),
            5,
            &[EvaluatedArgument::Column(&nulls); 2],
            &unknown,
            None,
            &vec![ExpectedRow::SqlNull; 5],
        ))
        .unwrap();
        let single = FunctionValueType::new(DataType::Int64, false);
        let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 4, -5, 2, 7]));
        let args = [super::value(single.clone())];
        check_scalar(&ScalarCase::new(
            call(name, &args),
            5,
            &[EvaluatedArgument::Column(&values)],
            &single,
            Some(&values),
            &vec![ExpectedRow::Value; 5],
        ))
        .unwrap();
    }
}

#[test]
fn top_level_null_wins_nan_loses_and_signed_zero_ties_keep_the_first() {
    use ExpectedRow::*;
    let left: ArrayRef = Arc::new(Float64Array::from(vec![
        Some(-2.0),
        Some(9.0),
        None,
        Some(-0.0),
        Some(f64::NAN),
        Some(3.0),
        Some(0.0),
    ]));
    let right: ArrayRef = Arc::new(Float64Array::from(vec![
        Some(5.0),
        Some(3.0),
        Some(7.0),
        Some(0.0),
        Some(8.0),
        None,
        Some(-0.0),
    ]));
    let ty = FunctionValueType::new(DataType::Float64, true);
    let args = [super::value(ty.clone()), super::value(ty.clone())];
    for (name, first, second) in [("greatest", 5.0, 9.0), ("least", -2.0, 3.0)] {
        let expected: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(first),
            Some(second),
            None,
            Some(-0.0),
            Some(8.0),
            None,
            Some(0.0),
        ]));
        let inputs = [&left, &right].map(EvaluatedArgument::Column);
        let rows = [Value, Value, SqlNull, Value, Value, SqlNull, Value];
        let mut case = ScalarCase::new(call(name, &args), 7, &inputs, &ty, Some(&expected), &rows);
        case.compare_values = Some(|actual, row, expected, index| {
            let bits = |array: &dyn Array, row| {
                array
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap()
                    .value(row)
                    .to_bits()
            };
            bits(actual, row) == bits(expected, index)
        });
        check_scalar(&case).unwrap();
    }
}

#[test]
fn nested_null_is_disfavored_inside_arrays_and_rows() {
    fn list(values: [Option<i64>; 5]) -> ArrayRef {
        Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(
            values.map(|item| Some([item])),
        ))
    }
    fn row(values: [Option<i64>; 5]) -> ArrayRef {
        Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("v", DataType::Int64, true)),
            Arc::new(Int64Array::from(values.to_vec())) as ArrayRef,
        )]))
    }
    for make in [list, row] {
        let left = make([None, Some(4), Some(3), None, Some(8)]);
        let right = make([Some(1), None, Some(8), Some(2), Some(7)]);
        let ty = FunctionValueType::new(left.data_type().clone(), false);
        let args = [super::value(ty.clone()), super::value(ty.clone())];
        for (name, middle, last) in [("greatest", 8, 8), ("least", 3, 7)] {
            let expected = make([Some(1), Some(4), Some(middle), Some(2), Some(last)]);
            check_scalar(&ScalarCase::new(
                call(name, &args),
                5,
                &[&left, &right].map(EvaluatedArgument::Column),
                &ty,
                Some(&expected),
                &vec![ExpectedRow::Value; 5],
            ))
            .unwrap();
        }
    }
}

#[test]
fn sparse_winners_use_distinct_original_compact_and_nonzero_constant_positions() {
    let ty = FunctionValueType::new(DataType::Float64, false);
    let pool = ConstantPool::try_new(
        Arc::new(ty.try_to_field("extrema constant").unwrap()),
        ty.clone(),
        Float64Array::from(vec![99.0, 4.0]).to_data(),
        ConstantPolicy {
            max_rows: 2,
            max_array_nodes: 1,
            max_logical_elements: 2,
            max_retained_buffer_bytes: 64,
            max_type_depth: 4,
            max_type_nodes: 4,
            max_dictionary_depth: 0,
            max_metadata_bytes: 256,
            max_library_validation_work: 65_536,
            max_library_validation_bytes: 8_192,
        },
        CompilePhase::Validate,
        &CompileRecorder::new(None),
    )
    .unwrap();
    let constant = pool.value(1).unwrap();
    let selection = Selection::try_sparse(6, &[1, 4, 5]).unwrap();
    let left: ArrayRef = Arc::new(Float64Array::from(vec![1.0, 6.0, 1.0, 1.0, 9.0, 2.0]));
    let right: ArrayRef = Arc::new(Float64Array::from(vec![7.0, 7.0, 7.0, 7.0, 3.0, 1.0]));
    let compact = SelectedValues::try_new(
        selection,
        &DataType::Float64,
        Arc::new(Float64Array::from(vec![7.0, 3.0, 1.0])),
        Box::new([]),
    )
    .unwrap();
    let args = [
        super::value(ty.clone()),
        super::value(ty.clone()),
        super::value(ty.clone()),
    ];
    let full = [
        EvaluatedArgument::Column(&left),
        EvaluatedArgument::Column(&right),
        EvaluatedArgument::Constant(&constant),
    ];
    let primary = [
        full[0],
        EvaluatedArgument::SelectedColumn(&compact),
        full[2],
    ];
    let expected: ArrayRef = Arc::new(Float64Array::from(vec![7.0, 7.0, 7.0, 7.0, 9.0, 4.0]));
    let rows = vec![ExpectedRow::Value; 6];
    let mut case = ScalarCase::new(
        call("greatest", &args),
        6,
        &full,
        &ty,
        Some(&expected),
        &rows,
    );
    case.primary_selection = Some(&[1, 4, 5]);
    case.primary_arguments = Some(&primary);
    case.broadcast_sources = &[(0, 4), (1, 5)];
    check_scalar(&case).unwrap();
}

#[test]
fn greatest_reads_the_last_value_of_a_wide_variadic_call() {
    use arrow_array::Int32Array;
    use novarocks_functions::{
        ScalarEvaluationInstance,
        testkit::{CountingAllocator, EvaluationRecorder},
    };

    let ty = FunctionValueType::new(DataType::Int32, false);
    let arguments = vec![super::value(ty); 4097];
    let kernel = super::prepare(&call("greatest", &arguments));
    assert_eq!(
        kernel.contract().selected().argument_types.len(),
        arguments.len()
    );
    let host = Arc::new(CountingAllocator::new(usize::MAX));
    let mut instance =
        ScalarEvaluationInstance::instantiate_with_allocator(kernel, Some(host.clone())).unwrap();
    let one: ArrayRef = Arc::new(Int32Array::from(vec![1]));
    let nine: ArrayRef = Arc::new(Int32Array::from(vec![9]));
    let mut inputs = vec![EvaluatedArgument::Column(&one); 4096];
    inputs.push(EvaluatedArgument::Column(&nine));
    let result = instance
        .evaluate(
            Selection::all(1),
            &inputs,
            &EvaluationRecorder::new(false, None),
        )
        .unwrap();
    assert!(result.errors().is_empty());
    assert_eq!(
        result
            .values()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap(),
        &Int32Array::from(vec![9])
    );
    drop(result);
    drop(instance);
    assert_eq!(host.outstanding(), 0);
}
