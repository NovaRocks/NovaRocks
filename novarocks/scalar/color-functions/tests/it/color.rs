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

use arrow_array::{ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, StringViewArray};
use arrow_schema::DataType;
use novarocks_color_functions::ColorFunctions;
use novarocks_functions::{
    DataFailureReason, EvaluatedArgument, FunctionArgument, FunctionIntrinsicRowError,
    FunctionValueType, FunctionVolatility,
    authoring::row::kernel_reason,
    testkit::{
        CallBinding, CallCase, installed_bundles,
        scalar::{
            ExpectedRow::{self, RowError, SqlNull, Value},
            ScalarCase, ScalarReport, check_scalar,
        },
    },
};
use novarocks_scalar_types::{
    CharacterKind, CharacterType, ValueKind, ValueLayout, ValueLogicalType, ValueTypeRef,
    ValueTypeStorageLifetime,
};

type Column = (FunctionValueType, ArrayRef);

fn colors(values: Vec<i32>) -> Column {
    (
        FunctionValueType::try_with_logical_type(DataType::Int32, true, ValueLogicalType::Color)
            .unwrap(),
        Arc::new(Int32Array::from(values)),
    )
}

fn text(width: u32, values: Vec<Option<&str>>) -> Column {
    let storage = ValueTypeStorageLifetime::pure();
    let value = ValueTypeRef::try_new(
        ValueKind::BoundedCharacter(CharacterType::new(CharacterKind::Varchar, width).unwrap()),
        true,
        storage.clone(),
    )
    .unwrap();
    (
        FunctionValueType::try_from_value(
            value,
            ValueLayout::try_new(&DataType::Utf8View, storage).unwrap(),
        )
        .unwrap(),
        Arc::new(StringViewArray::from(values)),
    )
}

fn bigint(values: Vec<Option<i64>>) -> Column {
    (
        FunctionValueType::new(DataType::Int64, true),
        Arc::new(Int64Array::from(values)),
    )
}

fn double(values: Vec<f64>) -> Column {
    (
        FunctionValueType::new(DataType::Float64, true),
        Arc::new(Float64Array::from(values)),
    )
}

fn invalid(message: &str) -> ExpectedRow<'_> {
    RowError {
        reason: DataFailureReason::Domain(kernel_reason::INVALID_FUNCTION_ARGUMENT),
        message,
        public_diagnostic: None,
    }
}

fn check(
    name: &str,
    inputs: &[Column],
    (result, values): Column,
    rows: &[ExpectedRow<'_>],
) -> ScalarReport {
    let catalogue = installed_bundles(&[&ColorFunctions]);
    let arguments = inputs
        .iter()
        .map(|(ty, _)| FunctionArgument::Value {
            value_type: ty.clone(),
            constant: None,
        })
        .collect::<Vec<_>>();
    let runtime = inputs
        .iter()
        .map(|(_, array)| EvaluatedArgument::Column(array))
        .collect::<Vec<_>>();
    let call = CallCase::scalar(name, &catalogue, CallBinding::User(name), &arguments);
    let mut case = ScalarCase::new(call, rows.len(), &runtime, &result, Some(&values), rows);
    let selected = rows
        .iter()
        .enumerate()
        .filter_map(|(i, row)| (i != 1 && !matches!(row, RowError { .. })).then_some(i))
        .collect::<Vec<_>>();
    case.additional_selection = Some(&selected);
    let report = check_scalar(&case).unwrap();
    let effects = report.pair.call_effects();
    assert_eq!(effects.value_stability, FunctionVolatility::Immutable);
    assert_eq!(
        effects.own_row_error,
        if name == "render" {
            FunctionIntrinsicRowError::NoRowError
        } else {
            FunctionIntrinsicRowError::MayRaise
        }
    );
    report
}

#[test]
fn color_palette_and_short_rgb_are_distinct() {
    check(
        "color",
        &[text(
            7,
            vec![
                Some("rEd"),
                Some("#ff0000"),
                Some("whıte"),
                Some("#F0a"),
                Some("#Ｆ00"),
                None,
                Some(" blue"),
            ],
        )],
        colors(vec![-2, 0, -8, 0xff00aa, 0, 0, 0]),
        &[
            Value,
            invalid("Invalid color: '#ff0000'"),
            Value,
            Value,
            invalid("Invalid color: '#Ｆ00'"),
            SqlNull,
            invalid("Invalid color: ' blue'"),
        ],
    );
}

#[test]
fn rgb_checks_channels_in_order_and_propagates_null() {
    check(
        "rgb",
        &[
            bigint(vec![
                Some(255),
                Some(256),
                Some(0),
                Some(0),
                Some(-1),
                Some(0),
            ]),
            bigint(vec![
                Some(0),
                Some(-1),
                Some(256),
                Some(255),
                None,
                Some(255),
            ]),
            bigint(vec![
                Some(128),
                Some(-1),
                Some(-1),
                Some(-1),
                Some(0),
                Some(1),
            ]),
        ],
        colors(vec![0xff0080, 0, 0, 0, 0, 0x00ff01]),
        &[
            Value,
            invalid("red must be between 0 and 255"),
            invalid("green must be between 0 and 255"),
            invalid("blue must be between 0 and 255"),
            SqlNull,
            Value,
        ],
    );
}

#[test]
fn color_interpolates_hsb_and_checks_rgb_endpoints() {
    let red = 0xff0000;
    let blue = 0x0000ff;
    check(
        "color",
        &[
            double(vec![
                0.5,
                0.,
                f64::NAN,
                1.,
                f64::NEG_INFINITY,
                f64::INFINITY,
            ]),
            colors(vec![red, -2, red, red, red, red]),
            colors(vec![blue, -5, blue, -5, blue, blue]),
        ],
        colors(vec![0x00ff00, 0, 0, 0, red, blue]),
        &[
            Value,
            invalid("lowColor not a valid RGB color"),
            Value,
            invalid("highColor not a valid RGB color"),
            Value,
            Value,
        ],
    );
    check(
        "color",
        &[
            double(vec![5., 5., 4., 6., 5., 47., 128.]),
            double(vec![0., 5., 5., 5., 10., 42., 0.]),
            double(vec![10., 5., 5., 5., 0., 52., 255.]),
            colors(vec![red, red, red, red, red, red, 0]),
            colors(vec![blue, blue, blue, blue, blue, 0xffff00, 0xffffff]),
        ],
        colors(vec![0x00ff00, 0, red, blue, 0x00ff00, 0xff8000, 0x808080]),
        &[Value, Value, Value, Value, Value, Value, Value],
    );
}

#[test]
fn render_preserves_utf8_and_uses_distinct_ansi_indexes() {
    check(
        "render",
        &[
            text(1, vec![Some("你"), Some("x"), None, Some(""), None]),
            colors(vec![0xff0000, -2, -1, 0, -8]),
        ],
        text(
            16,
            vec![
                Some("\x1b[38;5;196m你\x1b[0m"),
                Some("\x1b[38;5;1mx\x1b[0m"),
                None,
                Some("\x1b[38;5;16m\x1b[0m"),
                None,
            ],
        ),
        &[Value, Value, SqlNull, Value, SqlNull],
    );
    check(
        "render",
        &[(
            FunctionValueType::new(DataType::Boolean, true),
            Arc::new(BooleanArray::from(vec![
                Some(true),
                Some(false),
                None,
                Some(true),
                None,
            ])),
        )],
        text(
            16,
            vec![
                Some("\x1b[38;5;2m✓\x1b[0m"),
                Some("\x1b[38;5;1m✗\x1b[0m"),
                None,
                Some("\x1b[38;5;2m✓\x1b[0m"),
                None,
            ],
        ),
        &[Value, Value, SqlNull, Value, SqlNull],
    );
}

#[test]
fn render_formats_java_numbers() {
    check(
        "render",
        &[
            bigint(vec![Some(i64::MIN), None, Some(0), Some(i64::MAX)]),
            colors(vec![-2; 4]),
        ],
        text(
            35,
            vec![
                Some("\x1b[38;5;1m-9223372036854775808\x1b[0m"),
                None,
                Some("\x1b[38;5;1m0\x1b[0m"),
                Some("\x1b[38;5;1m9223372036854775807\x1b[0m"),
            ],
        ),
        &[Value, SqlNull, Value, Value],
    );
    check(
        "render",
        &[
            double(vec![
                1e7,
                -0.,
                1e-323,
                1e-3,
                f64::INFINITY,
                f64::NEG_INFINITY,
                f64::NAN,
            ]),
            colors(vec![-2; 7]),
        ],
        text(
            41,
            vec![
                Some("\x1b[38;5;1m1.0E7\x1b[0m"),
                Some("\x1b[38;5;1m-0.0\x1b[0m"),
                Some("\x1b[38;5;1m9.9E-324\x1b[0m"),
                Some("\x1b[38;5;1m0.001\x1b[0m"),
                Some("\x1b[38;5;1mInfinity\x1b[0m"),
                Some("\x1b[38;5;1m-Infinity\x1b[0m"),
                Some("\x1b[38;5;1mNaN\x1b[0m"),
            ],
        ),
        &[Value, Value, Value, Value, Value, Value, Value],
    );
}

#[test]
fn render_binding_preserves_color_identity_and_varchar_ceiling() {
    use novarocks_functions::{FunctionBindingError, FunctionResultType, testkit::CompileRecorder};

    let catalogue = installed_bundles(&[&ColorFunctions]);
    let bind = |first: FunctionValueType, second: FunctionValueType| {
        let args = [first, second].map(|value_type| FunctionArgument::Value {
            value_type,
            constant: None,
        });
        CallCase::scalar("render", &catalogue, CallBinding::User("render"), &args)
            .bind(&CompileRecorder::new(None))
    };
    let color = colors(vec![]).0;
    let integer = FunctionValueType::new(DataType::Int32, true);
    assert!(matches!(
        bind(text(1, vec![]).0, integer.clone()),
        Err(FunctionBindingError::NoMatchingOverload)
    ));
    assert!(matches!(
        bind(color.clone(), color.clone()),
        Err(FunctionBindingError::NoMatchingOverload)
    ));
    assert!(matches!(
        bind(FunctionValueType::new(DataType::Null, true), color.clone()),
        Err(FunctionBindingError::AmbiguousOverload { .. })
    ));
    let max = CharacterType::MAX_VARCHAR_LENGTH;
    for (first, result) in [
        (integer, text(35, vec![]).0),
        (text(max - 15, vec![]).0, text(max, vec![]).0),
        (
            text(max - 14, vec![]).0,
            FunctionValueType::new(DataType::Utf8View, true),
        ),
    ] {
        let bound = bind(first, color.clone()).unwrap();
        assert_eq!(
            bound.selected.result_type,
            FunctionResultType::Scalar(result)
        );
    }
}

#[test]
fn malformed_color_payloads_fail_only_when_read() {
    use novarocks_functions::{
        KernelFailure, PreparedPureKernel, ScalarEvaluationInstance, Selection,
        testkit::{CountingAllocator, EvaluationRecorder},
    };
    let report = check(
        "render",
        &[bigint(vec![Some(0); 4]), colors(vec![-2; 4])],
        text(35, vec![Some("\x1b[38;5;1m0\x1b[0m"); 4]),
        &[Value, Value, Value, Value],
    );
    let (_, values) = bigint(vec![Some(0); 3]);
    let (_, invalid) = colors(vec![-9, -2, 0x100_0000]);
    let args = [
        EvaluatedArgument::Column(&values),
        EvaluatedArgument::Column(&invalid),
    ];
    for prepared in [report.pair.fresh(), report.pair.frozen()] {
        let PreparedPureKernel::Scalar(kernel) = prepared.prepared() else {
            panic!("expected render scalar")
        };
        for row in [0, 1, 2] {
            let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
                kernel.clone(),
                Some(Arc::new(CountingAllocator::new(usize::MAX))),
            )
            .unwrap();
            let result = instance
                .evaluate(
                    Selection::try_sparse(3, &[row]).unwrap(),
                    &args,
                    &EvaluationRecorder::new(false, None),
                )
                .map(drop);
            if row == 1 {
                result.unwrap();
            } else {
                assert!(matches!(result, Err(KernelFailure::Internal(_))));
            }
        }
    }
}
