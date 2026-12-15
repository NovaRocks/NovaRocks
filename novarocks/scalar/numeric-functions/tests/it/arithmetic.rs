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

use super::support::{self, Control, argument as value_argument, catalogue, decimal, error};
use ExpectedRow::Value;
use arrow_array::{
    Array, ArrayRef, Decimal128Array, Decimal256Array, Float32Array, Float64Array, Int8Array,
    Int16Array, Int32Array, Int64Array,
};
use arrow_buffer::i256;
use arrow_schema::DataType;
use novarocks_functions::testkit::{
    CallBinding, CallCase,
    scalar::{Coverage, ExpectedRow, ScalarCase, ScalarReport, ValueComparator, check_scalar},
};
use novarocks_functions::{
    DataFailureReason, EvaluatedArgument, FunctionArgument, FunctionArgumentType,
    FunctionBindingError, FunctionBindingRequest, FunctionIntrinsicRowError, FunctionKind,
    FunctionResultType, PureKernelAbi, largeint,
};
use novarocks_scalar_types::{
    FunctionNullBehavior, FunctionValueType, OperatorFunction, ValueLogicalType,
};
use std::sync::Arc;

fn request(arguments: &[FunctionArgument]) -> FunctionBindingRequest<'_> {
    FunctionBindingRequest {
        arguments,
        logical_argument_count: arguments.len(),
        expected_result_type: None,
    }
}

fn check_negation(
    input: &ArrayRef,
    expected: &ArrayRef,
    value_type: &FunctionValueType,
    rows: &[ExpectedRow<'_>],
    compare_values: Option<ValueComparator>,
    additional_selection: Option<&[usize]>,
) -> ScalarReport {
    let catalogue = catalogue();
    let operator = OperatorFunction::Negation;
    let bindings = [value_argument(value_type.clone())];
    let name = format!("negation on {}", value_type.data_type());
    let call = CallCase::scalar(&name, catalogue, CallBinding::Operator(operator), &bindings);
    let arguments = [EvaluatedArgument::Column(input)];
    let mut case = ScalarCase::new(
        call,
        input.len(),
        &arguments,
        value_type,
        Some(expected),
        rows,
    );
    case.compare_values = compare_values;
    case.additional_selection = additional_selection;

    let report = check_scalar(&case).unwrap();
    let bound = report.pair.bound();
    assert_eq!(bound.function_id, operator.function_id());
    assert_eq!(
        bound.selected.argument_types.as_ref(),
        &[FunctionArgumentType::Value(value_type.clone())],
    );
    assert_eq!(
        bound.selected.result_type,
        FunctionResultType::Scalar(value_type.clone()),
    );
    assert_eq!(
        report.pair.fresh().implementation().abi,
        PureKernelAbi::ScalarV1
    );
    assert_eq!(
        report.pair.call_effects().null_behavior,
        FunctionNullBehavior::Strict
    );
    assert!(
        report
            .compile
            .iter()
            .all(|operation| !operation.baseline.is_empty())
    );
    assert!(!report.evaluation_replays.is_empty());
    report
}

fn check_signed_negation(
    input: ArrayRef,
    expected: ArrayRef,
    value_type: FunctionValueType,
    name: &str,
    minimum: impl std::fmt::Display,
) {
    let diagnostic = format!("{name} negation overflow: {minimum}");
    let error = ExpectedRow::RowError {
        reason: DataFailureReason::NumericOutOfRange,
        message: &diagnostic,
        public_diagnostic: Some(&diagnostic),
    };
    let rows = [
        error.clone(),
        ExpectedRow::Value,
        ExpectedRow::Value,
        ExpectedRow::SqlNull,
        error,
        ExpectedRow::Value,
    ];
    for additional in [None, Some(&[1, 3, 4, 5][..])] {
        let report = check_negation(&input, &expected, &value_type, &rows, None, additional);
        assert_eq!(
            report.pair.call_effects().own_row_error,
            FunctionIntrinsicRowError::MayRaise
        );
        let sparse = report
            .runs
            .iter()
            .filter(|run| run.coverage.contains(&Coverage::DefaultSparse))
            .collect::<Vec<_>>();
        assert_eq!(sparse.len(), 2);
        for run in sparse {
            assert_eq!(run.context.selected_rows, [1, 3, 4]);
            let [overflow] = run.errors.as_ref() else {
                panic!("the selected minimum must report exactly one row error");
            };
            assert_eq!(overflow.selected_ordinal(), 2);
            assert_eq!(run.context.selected_rows[overflow.selected_ordinal()], 4);
            assert!(run.values.is_null(1));
            assert!(run.values.is_null(2));
        }
        if let Some(additional) = additional {
            let additional_runs = report
                .runs
                .iter()
                .filter(|run| run.coverage.contains(&Coverage::AdditionalSelection))
                .collect::<Vec<_>>();
            assert_eq!(additional_runs.len(), 2);
            for run in additional_runs {
                assert_eq!(run.context.selected_rows, additional);
                assert_eq!(
                    run.values.slice(3, 1).to_data(),
                    expected.slice(5, 1).to_data()
                );
            }
        }
    }
}

#[test]
fn negation_checks_all_signed_minima_at_the_actual_selected_ordinal() {
    macro_rules! check {
        ($array:ty, $native:ty, $carrier:expr, $name:literal) => {{
            let input: ArrayRef = Arc::new(<$array>::from(vec![
                Some(<$native>::MIN),
                Some(7),
                Some(99),
                None,
                Some(<$native>::MIN),
                Some(-5),
            ]));
            let expected: ArrayRef = Arc::new(<$array>::from(vec![
                None,
                Some(-7),
                Some(-99),
                None,
                None,
                Some(5),
            ]));
            check_signed_negation(
                input,
                expected,
                FunctionValueType::new($carrier, true),
                $name,
                <$native>::MIN,
            );
        }};
    }

    check!(Int8Array, i8, DataType::Int8, "tinyint");
    check!(Int16Array, i16, DataType::Int16, "smallint");
    check!(Int32Array, i32, DataType::Int32, "integer");
    check!(Int64Array, i64, DataType::Int64, "bigint");

    let input = largeint::array_from_i128(&[
        Some(i128::MIN),
        Some(7),
        Some(99),
        None,
        Some(i128::MIN),
        Some(-5),
    ])
    .unwrap();
    let expected =
        largeint::array_from_i128(&[None, Some(-7), Some(-99), None, None, Some(5)]).unwrap();
    check_signed_negation(
        input,
        expected,
        FunctionValueType::try_with_logical_type(
            DataType::FixedSizeBinary(16),
            true,
            ValueLogicalType::LargeInt,
        )
        .unwrap(),
        "largeint",
        i128::MIN,
    );
}

#[test]
fn negation_preserves_ieee_values_and_sql_nulls_in_both_float_widths() {
    macro_rules! check {
        ($array:ty, $native:ty, $carrier:expr) => {{
            let input: ArrayRef = Arc::new(<$array>::from(vec![
                Some(0.0),
                Some(-0.0),
                Some(<$native>::NAN),
                Some(-13.5),
                None,
            ]));
            let expected: ArrayRef = Arc::new(<$array>::from(vec![
                Some(-0.0),
                Some(0.0),
                Some(<$native>::NAN),
                Some(13.5),
                None,
            ]));
            let report = check_negation(
                &input,
                &expected,
                &FunctionValueType::new($carrier, true),
                &[
                    ExpectedRow::Value,
                    ExpectedRow::Value,
                    ExpectedRow::Value,
                    ExpectedRow::Value,
                    ExpectedRow::SqlNull,
                ],
                Some(|actual, actual_ordinal, expected, expected_row| {
                    let actual = actual
                        .as_any()
                        .downcast_ref::<$array>()
                        .unwrap()
                        .value(actual_ordinal);
                    let expected = expected
                        .as_any()
                        .downcast_ref::<$array>()
                        .unwrap()
                        .value(expected_row);
                    if expected.is_nan() {
                        actual.is_nan()
                    } else {
                        actual.to_bits() == expected.to_bits()
                    }
                }),
                None,
            );
            assert_eq!(
                report.pair.call_effects().own_row_error,
                FunctionIntrinsicRowError::NoRowError
            );
        }};
    }
    check!(Float32Array, f32, DataType::Float32);
    check!(Float64Array, f64, DataType::Float64);
}

#[test]
fn negation_preserves_decimal_precision_scale_nullability_and_carrier() {
    let positive: i256 = "128000000000000000000000000000000000005".parse().unwrap();
    let negative: i256 = "-128000000000000000000000000000000000005".parse().unwrap();
    for nullable in [true, false] {
        let middle128 = (!nullable).then_some(0);
        let middle256 = (!nullable).then_some(i256::ZERO);
        let input128: ArrayRef = Arc::new(
            Decimal128Array::from(vec![Some(9_876), middle128, Some(-12_345), Some(100)])
                .with_precision_and_scale(18, 4)
                .unwrap(),
        );
        let input256: ArrayRef = Arc::new(
            Decimal256Array::from(vec![
                Some(positive),
                middle256,
                Some(negative),
                Some(i256::ZERO),
            ])
            .with_precision_and_scale(54, 7)
            .unwrap(),
        );
        let expected128: ArrayRef = Arc::new(
            Decimal128Array::from(vec![Some(-9_876), middle128, Some(12_345), Some(-100)])
                .with_precision_and_scale(18, 4)
                .unwrap(),
        );
        let expected256: ArrayRef = Arc::new(
            Decimal256Array::from(vec![
                Some(negative),
                middle256,
                Some(positive),
                Some(i256::ZERO),
            ])
            .with_precision_and_scale(54, 7)
            .unwrap(),
        );

        for (input, expected) in [(input128, expected128), (input256, expected256)] {
            let ty = FunctionValueType::new(expected.data_type().clone(), nullable);
            let middle = if nullable {
                ExpectedRow::SqlNull
            } else {
                Value
            };
            let report = check_negation(
                &input,
                &expected,
                &ty,
                &[Value, middle, Value, Value],
                None,
                None,
            );
            assert_eq!(
                report.pair.call_effects().own_row_error,
                FunctionIntrinsicRowError::NoRowError
            );
        }
    }
}

#[test]
fn negation_rejects_hidden_names_unsupported_types_and_exact_overload_changes() {
    let catalog = catalogue();
    let metadata = catalog.metadata();
    let operator = OperatorFunction::Negation;
    let id = operator.function_id();
    let small = [value_argument(FunctionValueType::new(
        DataType::Int16,
        false,
    ))];
    assert!(matches!(
        metadata.resolve_bound_user(
            operator.catalog_name(),
            FunctionKind::Scalar,
            request(&small),
            &Control
        ),
        Err(FunctionBindingError::HiddenFunction)
    ));
    let initial = metadata
        .resolve_bound_trusted_by_id(&id, FunctionKind::Scalar, request(&small), &Control)
        .unwrap();
    let late = [value_argument(FunctionValueType::new(
        DataType::Int16,
        true,
    ))];
    let final_binding = metadata
        .resolve_bound_trusted_at_overload(
            &id,
            FunctionKind::Scalar,
            &initial.selected.overload,
            request(&late),
            &Control,
        )
        .unwrap();
    assert_eq!(final_binding.selected.overload, initial.selected.overload);
    assert_eq!(
        final_binding.selected.result_type,
        FunctionResultType::Scalar(FunctionValueType::new(DataType::Int16, true))
    );
    let wide = [value_argument(FunctionValueType::new(
        DataType::Int64,
        false,
    ))];
    assert!(matches!(
        metadata.resolve_bound_trusted_at_overload(
            &id,
            FunctionKind::Scalar,
            &initial.selected.overload,
            request(&wide),
            &Control
        ),
        Err(FunctionBindingError::NoMatchingOverload)
    ));

    let unknown = [value_argument(FunctionValueType::new(DataType::Null, true))];
    // The assembled catalogue adds both interval families to this set.
    let numeric = metadata
        .resolve_bound_trusted_by_id(&id, FunctionKind::Scalar, request(&unknown), &Control)
        .unwrap();
    assert_eq!(
        numeric.selected.result_type,
        FunctionResultType::Scalar(FunctionValueType::new(DataType::Int8, true))
    );

    for carrier in [
        DataType::Boolean,
        DataType::Utf8,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
        DataType::Float16,
        DataType::Decimal32(8, 4),
        DataType::Decimal64(15, 3),
        DataType::FixedSizeBinary(16),
    ] {
        let arguments = [value_argument(FunctionValueType::new(
            carrier.clone(),
            true,
        ))];
        assert!(
            matches!(
                metadata.resolve_bound_trusted_by_id(
                    &id,
                    FunctionKind::Scalar,
                    request(&arguments),
                    &Control
                ),
                Err(FunctionBindingError::NoMatchingOverload)
            ),
            "unexpected selection for {carrier:?}"
        );
    }
}

const BINARY: [OperatorFunction; 5] = [
    OperatorFunction::Add,
    OperatorFunction::Subtract,
    OperatorFunction::Multiply,
    OperatorFunction::Divide,
    OperatorFunction::Modulo,
];

#[test]
fn all_binary_operators_reject_retired_wide_operands_and_other_fixed_domains() {
    let fixed = |domain| {
        FunctionValueType::try_with_logical_type(DataType::FixedSizeBinary(16), false, domain)
            .unwrap()
    };
    let wide = fixed(ValueLogicalType::LargeInt);
    let bigint = FunctionValueType::new(DataType::Int64, false);
    for operator in BINARY {
        let args = [
            value_argument(bigint.clone()),
            value_argument(bigint.clone()),
        ];
        let bind = |args: &[FunctionArgument]| {
            CallCase::scalar(
                operator.catalog_name(),
                catalogue(),
                CallBinding::Operator(operator),
                args,
            )
            .bind(&Control)
        };
        let bound = bind(&args).unwrap();
        assert_eq!(
            bound.selected.result_type,
            FunctionResultType::Scalar(bigint.clone())
        );
        let id = operator.function_id();
        let retired = novarocks_functions::FunctionOverloadId::try_new(format!(
            "builtin.scalar/{}/internal-wide-v1",
            operator.catalog_name()
        ))
        .unwrap();
        let exact = CallCase::scalar(
            "retired",
            catalogue(),
            CallBinding::Exact {
                function: &id,
                overload: &retired,
            },
            &args,
        );
        assert!(exact.bind(&Control).is_err());
        for lhs in [
            wide.clone(),
            fixed(ValueLogicalType::Physical),
            fixed(ValueLogicalType::Uuid),
        ] {
            for rhs in [
                wide.clone(),
                bigint.clone(),
                FunctionValueType::new(DataType::Decimal128(2, 1), false),
            ] {
                for args in [
                    [value_argument(lhs.clone()), value_argument(rhs.clone())],
                    [value_argument(rhs.clone()), value_argument(lhs.clone())],
                ] {
                    assert_eq!(
                        bind(&args).unwrap_err(),
                        FunctionBindingError::NoMatchingOverload
                    );
                }
            }
        }
    }
}

#[test]
fn mixed_integer_and_decimal_bind_independent_precision_and_scale() {
    for (operator, source, precision, result) in [
        (
            OperatorFunction::Add,
            DataType::Int32,
            10,
            DataType::Decimal128(13, 2),
        ),
        (
            OperatorFunction::Divide,
            DataType::Int16,
            5,
            DataType::Decimal128(13, 6),
        ),
    ] {
        let decimal = FunctionValueType::new(DataType::Decimal128(3, 2), true);
        let args = [
            value_argument(FunctionValueType::new(source, false)),
            value_argument(decimal.clone()),
        ];
        let selected = CallCase::scalar(
            operator.catalog_name(),
            catalogue(),
            CallBinding::Operator(operator),
            &args,
        )
        .bind(&Control)
        .unwrap()
        .selected;
        assert_eq!(
            selected.argument_types.as_ref(),
            &[
                FunctionArgumentType::Value(FunctionValueType::new(
                    DataType::Decimal128(precision, 0),
                    false
                )),
                FunctionArgumentType::Value(decimal),
            ]
        );
        assert_eq!(
            selected.result_type,
            FunctionResultType::Scalar(FunctionValueType::new(result, true))
        );
    }
}

fn binary(
    operator: OperatorFunction,
    inputs: [ArrayRef; 2],
    expected: ArrayRef,
    rows: &[ExpectedRow<'_>],
) {
    let bindings = support::arguments(&inputs);
    let call = CallCase::scalar(
        operator.catalog_name(),
        catalogue(),
        CallBinding::Operator(operator),
        &bindings,
    );
    let runtime = inputs.each_ref().map(EvaluatedArgument::Column);
    let result = FunctionValueType::new(expected.data_type().clone(), false);
    let case = ScalarCase::new(call, rows.len(), &runtime, &result, Some(&expected), rows);
    let report = check_scalar(&case).unwrap();
    assert_eq!(report.pair.bound().function_id, operator.function_id());
    let errors = if result.data_type().is_floating() {
        FunctionIntrinsicRowError::NoRowError
    } else {
        FunctionIntrinsicRowError::MayRaise
    };
    assert_eq!(report.pair.call_effects().own_row_error, errors);
    if operator == OperatorFunction::Modulo {
        let public = support::check("mod", &inputs, expected, false, rows);
        assert_ne!(public.pair.bound().function_id, operator.function_id());
    }
}

#[test]
fn signed_arithmetic_preserves_width_and_reports_only_selected_errors() {
    use OperatorFunction::*;
    let zero = error(DataFailureReason::DivisionByZero, "Division by zero");
    macro_rules! signed {
        ($array:ty,$ty:ty) => {{
            let min = <$ty>::MIN;
            let max = <$ty>::MAX;
            let array = |values: Vec<$ty>| Arc::new(<$array>::from(values)) as ArrayRef;
            for (op, left, right, symbol, answer) in [
                (Add, max, 1, "+", 9),
                (Subtract, min, 1, "-", 5),
                (Multiply, max, 2, "*", 14),
                (Divide, min, -1, "/", 3),
            ] {
                let message =
                    format!("Arithmetic overflow: Overflow happened on: {left} {symbol} {right}");
                let overflow = error(DataFailureReason::NumericOutOfRange, &message);
                binary(
                    op,
                    [array(vec![7, left, 7, 7]), array(vec![2, right, 2, 2])],
                    Arc::new(<$array>::from(vec![
                        Some(answer),
                        None,
                        Some(answer),
                        Some(answer),
                    ])),
                    &[Value, overflow, Value, Value],
                );
            }
            for (op, answer) in [(Divide, -3), (Modulo, -1)] {
                binary(
                    op,
                    [array(vec![-7, 3, -7, -7]), array(vec![2, 0, 2, 2])],
                    Arc::new(<$array>::from(vec![
                        Some(answer),
                        None,
                        Some(answer),
                        Some(answer),
                    ])),
                    &[Value, zero.clone(), Value, Value],
                );
            }
            binary(
                Modulo,
                [array(vec![min, 7, min, -7]), array(vec![-1, -2, 1, 2])],
                array(vec![0, 1, 0, -1]),
                &[Value, Value, Value, Value],
            );
        }};
    }
    signed!(Int8Array, i8);
    signed!(Int16Array, i16);
    signed!(Int32Array, i32);
    signed!(Int64Array, i64);
}

#[test]
fn decimal_arithmetic_uses_both_scales_and_reports_overflow_and_zero() {
    use OperatorFunction::*;
    for (op, p, s, expected) in [
        (Add, 7, 3, 17720),
        (Subtract, 7, 3, 13120),
        (Multiply, 9, 5, 3546600),
    ] {
        binary(
            op,
            [decimal(vec![1542; 4], 5, 2), decimal(vec![2300; 4], 4, 3)],
            decimal(vec![expected; 4], p, s),
            &[Value, Value, Value, Value],
        );
    }
    for (op, p, s, expected) in [(Divide, 13, 7, 67043478), (Modulo, 4, 3, 1620)] {
        let result =
            Decimal128Array::from(vec![Some(expected), None, Some(expected), Some(expected)])
                .with_precision_and_scale(p, s)
                .unwrap();
        binary(
            op,
            [
                decimal(vec![1542, 1234, 1542, 1542], 5, 2),
                decimal(vec![2300, 0, 2300, 2300], 4, 3),
            ],
            Arc::new(result),
            &[
                Value,
                error(DataFailureReason::DivisionByZero, "Division by zero"),
                Value,
                Value,
            ],
        );
    }
    let maximum = 10_i128.pow(38) - 1;
    let result = Decimal128Array::from(vec![Some(2), None, Some(4), Some(5)])
        .with_precision_and_scale(38, 0)
        .unwrap();
    binary(
        Add,
        [
            decimal(vec![1, maximum, 3, 4], 38, 0),
            decimal(vec![1; 4], 1, 0),
        ],
        Arc::new(result),
        &[
            Value,
            error(DataFailureReason::NumericOutOfRange, "Decimal overflow"),
            Value,
            Value,
        ],
    );
}

#[test]
fn real_and_double_division_and_modulo_keep_ieee_values() {
    macro_rules! floating {
        ($array:ty,$ty:ty) => {{
            let array = |values: Vec<$ty>| Arc::new(<$array>::from(values)) as ArrayRef;
            let infinity = <$ty>::INFINITY;
            let nan = <$ty>::NAN;
            for (operator, expected) in [
                (
                    OperatorFunction::Divide,
                    vec![2.5, -2.5, infinity, -infinity],
                ),
                (OperatorFunction::Modulo, vec![1.0, -1.0, nan, nan]),
            ] {
                let inputs = [
                    array(vec![5.0, -5.0, 1.0, -1.0]),
                    array(vec![2.0, 2.0, 0.0, 0.0]),
                ];
                let report_inputs = support::arguments(&inputs);
                let result = FunctionValueType::new(inputs[0].data_type().clone(), false);
                let runtime = inputs.each_ref().map(EvaluatedArgument::Column);
                let expected = array(expected);
                let rows = [Value, Value, Value, Value];
                for binding in [CallBinding::Operator(operator), CallBinding::User("mod")] {
                    if operator != OperatorFunction::Modulo
                        && matches!(binding, CallBinding::User(_))
                    {
                        continue;
                    }
                    let call = CallCase::scalar(
                        operator.catalog_name(),
                        catalogue(),
                        binding,
                        &report_inputs,
                    );
                    let mut case =
                        ScalarCase::new(call, 4, &runtime, &result, Some(&expected), &rows);
                    case.compare_values = Some(|a, i, b, j| {
                        let a = a.as_any().downcast_ref::<$array>().unwrap().value(i);
                        let b = b.as_any().downcast_ref::<$array>().unwrap().value(j);
                        a.to_bits() == b.to_bits() || a.is_nan() && b.is_nan()
                    });
                    assert_eq!(
                        check_scalar(&case)
                            .unwrap()
                            .pair
                            .call_effects()
                            .own_row_error,
                        FunctionIntrinsicRowError::NoRowError
                    );
                }
            }
        }};
    }
    floating!(Float32Array, f32);
    floating!(Float64Array, f64);
}
