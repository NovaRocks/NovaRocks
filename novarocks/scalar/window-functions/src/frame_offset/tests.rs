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

//! Exercise the trusted binding and both fresh and frozen scalar installs.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, Decimal128Array, Decimal256Array, Float64Array, Int32Array, Int64Array,
    builder::FixedSizeBinaryBuilder,
};
use arrow_buffer::i256;
use arrow_schema::DataType;
use novarocks_failure_types::kernel_reason::INVALID_WINDOW_FRAME;
use novarocks_functions::{
    DataFailureReason, EvaluatedArgument, FunctionArgument, FunctionArgumentType,
    FunctionBindingError, FunctionId, FunctionValueType,
    testkit::{
        CallBinding, CallCase, CompileRecorder, installed_bundles,
        scalar::{ExpectedRow, ExpectedRow::Value, ScalarCase, check_scalar},
    },
};
use novarocks_scalar_types::{
    IntervalField, IntervalQualifier, TemporalCarrier, TemporalMicros, TemporalPrecision,
    TemporalType, TemporalValue, ValueKind, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime,
};

const DISTANCE: &str = "window_frame_distance";
const OFFSET: &str = "window_frame_offset";
const ERROR: ExpectedRow<'static> = ExpectedRow::RowError {
    reason: DataFailureReason::Domain(INVALID_WINDOW_FRAME),
    message: "Window frame offset value must not be negative or null",
    public_diagnostic: None,
};

fn check(
    name: &str,
    ty: FunctionValueType,
    values: ArrayRef,
    expected: ArrayRef,
    rows: &[ExpectedRow<'_>],
) {
    let catalog = installed_bundles(&[&crate::WindowFunctions]);
    let id = FunctionId::try_new(format!("builtin.scalar/{name}/v1")).unwrap();
    let args = [FunctionArgument::Value {
        value_type: ty.clone(),
        constant: None,
    }];
    let control = CompileRecorder::new(None);
    let public = CallCase::scalar(name, &catalog, CallBinding::User(name), &args);
    assert!(matches!(
        public.bind(&control),
        Err(FunctionBindingError::HiddenFunction)
    ));
    let call = CallCase::scalar(name, &catalog, CallBinding::Trusted(&id), &args);
    let selected = call.bind(&control).unwrap().selected;
    assert_eq!(
        selected.argument_types.as_ref(),
        &[FunctionArgumentType::Value(ty.clone())]
    );
    let result = if name == DISTANCE {
        FunctionValueType::new(DataType::Int64, false)
    } else {
        ty.with_nullable(false).unwrap()
    };
    check_scalar(&ScalarCase::new(
        call,
        values.len(),
        &[EvaluatedArgument::Column(&values)],
        &result,
        Some(&expected),
        rows,
    ))
    .unwrap();
}

#[test]
fn frame_distance_rejects_unsigned_floating_and_scaled_arguments() {
    let catalog = installed_bundles(&[&crate::WindowFunctions]);
    let id = FunctionId::try_new("builtin.scalar/window_frame_distance/v1").unwrap();
    for ty in [
        DataType::UInt64,
        DataType::Float64,
        DataType::Decimal128(12, 1),
    ] {
        let args = [FunctionArgument::Value {
            value_type: FunctionValueType::new(ty, true),
            constant: None,
        }];
        let call = CallCase::scalar(DISTANCE, &catalog, CallBinding::Trusted(&id), &args);
        assert!(matches!(
            call.bind(&CompileRecorder::new(None)),
            Err(FunctionBindingError::NoMatchingOverload)
        ));
    }
}

#[test]
fn frame_distance_validates_before_saturating_at_the_declared_precision() {
    for (precision, input, output) in [
        (18, 23, 23),
        (19, 23, 23),
        (19, i128::from(i64::MAX) + 1, i64::MAX),
        (20, 0, i64::MAX),
        (38, 1, i64::MAX),
    ] {
        let decimal = Decimal128Array::from(vec![Some(input), Some(-1), None, Some(input)])
            .with_precision_and_scale(precision, 0)
            .unwrap();
        check(
            DISTANCE,
            FunctionValueType::new(DataType::Decimal128(precision, 0), true),
            Arc::new(decimal),
            Arc::new(Int64Array::from(vec![
                Some(output),
                None,
                None,
                Some(output),
            ])),
            &[Value, ERROR, ERROR, Value],
        );
    }
    let wide = Decimal256Array::from(vec![
        i256::ZERO,
        i256::from_i128(-1),
        i256::ONE,
        i256::from_i128(-2),
        i256::from_i128(2),
    ])
    .with_precision_and_scale(54, 0)
    .unwrap();
    check(
        DISTANCE,
        FunctionValueType::new(DataType::Decimal256(54, 0), true),
        Arc::new(wide),
        Arc::new(Int64Array::from(vec![
            Some(i64::MAX),
            None,
            Some(i64::MAX),
            None,
            Some(i64::MAX),
        ])),
        &[Value, ERROR, Value, ERROR, Value],
    );
    check(
        DISTANCE,
        FunctionValueType::new(DataType::Int32, true),
        Arc::new(Int32Array::from(vec![None, Some(-1), Some(0), Some(3)])),
        Arc::new(Int64Array::from(vec![None, None, Some(0), Some(3)])),
        &[ERROR, ERROR, Value, Value],
    );
}

#[test]
fn range_offset_rejects_nan_and_preserves_float_and_decimal_values() {
    let floats: ArrayRef = Arc::new(Float64Array::from(vec![
        Some(-0.0),
        Some(f64::NAN),
        Some(f64::INFINITY),
        None,
        Some(-1.0),
    ]));
    check(
        OFFSET,
        FunctionValueType::new(DataType::Float64, true),
        floats.clone(),
        floats,
        &[Value, ERROR, Value, ERROR, ERROR],
    );
    let decimals: ArrayRef = Arc::new(
        Decimal128Array::from(vec![Some(1), None, Some(-1), Some(0)])
            .with_precision_and_scale(20, 2)
            .unwrap(),
    );
    check(
        OFFSET,
        FunctionValueType::new(DataType::Decimal128(20, 2), true),
        decimals.clone(),
        decimals,
        &[Value, ERROR, ERROR, Value],
    );
}

fn interval(ty: TemporalType) -> FunctionValueType {
    let storage = ValueTypeStorageLifetime::pure();
    let value = ValueTypeRef::try_new(ValueKind::Temporal(ty), true, storage.clone()).unwrap();
    let layout = ValueLayout::try_new(&ty.carrier(), storage).unwrap();
    FunctionValueType::try_from_value(value, layout).unwrap()
}

#[test]
fn range_offset_retains_both_interval_families_and_checks_submicrosecond_sign() {
    use IntervalField::{Day, Month, Second, Year};
    let months = TemporalType::Interval(
        IntervalQualifier::new(Year, Month, 2, TemporalPrecision::WHOLE_SECONDS).unwrap(),
    );
    let values: ArrayRef = Arc::new(Int32Array::from(vec![Some(-1), None, Some(18), Some(0)]));
    check(
        OFFSET,
        interval(months),
        values.clone(),
        values,
        &[ERROR, ERROR, Value, Value],
    );

    let time = TemporalType::Interval(
        IntervalQualifier::new(Day, Second, 2, TemporalPrecision::PICOSECONDS).unwrap(),
    );
    let mut values = FixedSizeBinaryBuilder::new(12);
    for picos in [-1, 0, 1, -2] {
        let value = TemporalValue::IntervalDayTime(TemporalMicros::from_picos(picos).unwrap());
        let TemporalCarrier::Wide(raw) = value.to_carrier(time).unwrap() else {
            unreachable!()
        };
        values.append_value(raw).unwrap();
    }
    let values: ArrayRef = Arc::new(values.finish());
    check(
        OFFSET,
        interval(time),
        values.clone(),
        values,
        &[ERROR, Value, Value, ERROR],
    );
}
