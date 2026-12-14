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

use super::support::{bind, check, decimal, error};
use arrow_array::{
    ArrayRef, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
};
use arrow_schema::DataType;
use novarocks_functions::{
    DataFailureReason, FunctionBindingError,
    FunctionIntrinsicRowError::{MayRaise, NoRowError},
    testkit::scalar::ExpectedRow::{SqlNull, Value},
};
use std::sync::Arc;

#[test]
fn signed_abs_checks_its_selected_width_and_preserves_later_rows() {
    macro_rules! check_signed {
        ($array:ty,$native:ty) => {{
            let input = Arc::new(<$array>::from(vec![0, <$native>::MIN, -6, 7])) as ArrayRef;
            let result = Arc::new(<$array>::from(vec![Some(0), None, Some(6), Some(7)]));
            let report = check(
                "abs",
                &[input],
                result,
                false,
                &[
                    Value,
                    error(
                        DataFailureReason::NumericOutOfRange,
                        "Absolute value exceeds the signed result width",
                    ),
                    Value,
                    Value,
                ],
            );
            assert_eq!(report.pair.call_effects().own_row_error, MayRaise);
        }};
    }
    check_signed!(Int8Array, i8);
    check_signed!(Int16Array, i16);
    check_signed!(Int32Array, i32);
    check_signed!(Int64Array, i64);
    for bad in [DataType::Utf8, DataType::Boolean] {
        assert_eq!(
            bind("abs", &[bad]).unwrap_err(),
            FunctionBindingError::NoMatchingOverload
        );
    }
}

#[test]
fn decimal_math_keeps_scale_or_derives_integral_precision() {
    for (name, p, s, values) in [
        ("abs", 4, 2, vec![154, 154, 0, 100]),
        ("sign", 1, 0, vec![-1, 1, 0, -1]),
        ("floor", 3, 0, vec![-2, 1, 0, -1]),
        ("ceil", 3, 0, vec![-1, 2, 0, -1]),
        ("ceiling", 3, 0, vec![-1, 2, 0, -1]),
    ] {
        let report = check(
            name,
            &[decimal(vec![-154, 154, 0, -100], 4, 2)],
            decimal(values, p, s),
            false,
            &[Value, Value, Value, Value],
        );
        assert_eq!(report.pair.call_effects().own_row_error, NoRowError);
    }
}

#[test]
fn sign_preserves_negative_zero_and_nan_and_abs_clears_the_sign_bit() {
    let input = Arc::new(Float32Array::from(vec![
        f32::NAN,
        -0.0,
        f32::NEG_INFINITY,
        2.0,
    ])) as ArrayRef;
    for (name, expected) in [
        ("sign", vec![f32::NAN, -0.0, -1.0, 1.0]),
        ("abs", vec![f32::NAN, 0.0, f32::INFINITY, 2.0]),
    ] {
        let report = check(
            name,
            std::slice::from_ref(&input),
            Arc::new(Float32Array::from(expected)),
            false,
            &[Value, Value, Value, Value],
        );
        assert_eq!(report.pair.call_effects().own_row_error, NoRowError);
    }
}

#[test]
fn log_base_keeps_order_and_non_finite_results() {
    let base = Arc::new(Float64Array::from(vec![
        Some(2.0),
        Some(8.0),
        Some(2.0),
        Some(1.0),
        Some(-2.0),
        None,
    ]));
    let values = Arc::new(Float64Array::from(vec![8.0, 2.0, 0.0, 8.0, 8.0, 8.0]));
    check(
        "log",
        &[base, values],
        Arc::new(Float64Array::from(vec![
            Some(3.0),
            Some(0.33333333333333337),
            Some(f64::NEG_INFINITY),
            Some(f64::INFINITY),
            Some(f64::NAN),
            None,
        ])),
        true,
        &[Value, Value, Value, Value, Value, SqlNull],
    );
}

#[test]
fn elementary_math_uses_exact_names_and_real_constants() {
    use std::f64::consts::{E, FRAC_PI_2, FRAC_PI_4, PI};
    for (name, value) in [("pi", PI), ("e", E)] {
        check(
            name,
            &[],
            Arc::new(Float64Array::from(vec![value; 4])),
            false,
            &[Value, Value, Value, Value],
        );
    }
    for (name, value, expected) in [
        ("sqrt", -1.0, f64::NAN),
        ("cbrt", -8.0, -2.0),
        ("exp", 1.0, E),
        ("ln", E, 1.0),
        ("log2", 8.0, 3.0),
        ("log10", 100.0, 2.0),
        ("sin", FRAC_PI_2, 1.0),
        ("cos", PI, -1.0),
        ("tan", FRAC_PI_4, 1.0),
        ("asin", 1.0, FRAC_PI_2),
        ("acos", -1.0, PI),
        ("atan", 1.0, FRAC_PI_4),
        ("radians", 180.0, PI),
        ("degrees", PI, 180.0),
    ] {
        check(
            name,
            &[Arc::new(Float64Array::from(vec![value; 4]))],
            Arc::new(Float64Array::from(vec![expected; 4])),
            false,
            &[Value, Value, Value, Value],
        );
    }
}
