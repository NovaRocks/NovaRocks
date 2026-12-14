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

use super::support::{Control, arguments, catalogue, check, decimal, error, instance, prepare};
use arrow_array::{
    Array, ArrayRef, Decimal128Array, Float64Array, Int64Array, StringArray, StringViewArray,
};
use arrow_schema::DataType;
use novarocks_functions::{
    DataFailureReason, EvaluatedArgument, FunctionArgument, FunctionKind, FunctionValueType,
    KernelEvaluationControl, KernelFailure, Selection,
    authoring::row::kernel_reason::{INVALID_FUNCTION_ARGUMENT, NUMERIC_OUT_OF_RANGE},
    testkit::{
        CallBinding, CallCase,
        scalar::{
            ExpectedRow::{SqlNull, Value},
            ScalarCase, check_scalar,
        },
    },
};
use novarocks_scalar_types::{CharacterKind, ValueKind};
use std::{collections::BTreeSet, sync::Arc, time::Duration};

const INVALID: DataFailureReason = DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT);
const RANGE: DataFailureReason = DataFailureReason::Domain(NUMERIC_OUT_OF_RANGE);
const PARSERS: [&str; 2] = ["parse_data_size", "parse_presto_data_size"];

#[test]
fn data_size_validates_the_whole_number_before_precision_and_carrier_overflow() {
    let inputs = [
        Some("1B"),
        Some("99999999999999999999999999999999999999.9B"),
        Some("170141183460469231731687303715884105728B"),
        Some("١.٥kB"),
        Some("100000000000000000000000000000000000000B"),
        Some("170141183460469231731687303715884105727.9B"),
        Some("166153499473114484112975882535043072kB"),
        Some("340282366920938463463374607431768211456B"),
        Some("340282366920938463463374607431768211456xB"),
        Some("99999999999999999999999999999999999999YB"),
        Some("1KB"),
        None,
        Some("2kB"),
    ];
    let max = 10_i128.pow(38) - 1;
    let values: ArrayRef = Arc::new(
        Decimal128Array::from(vec![
            Some(1),
            Some(max),
            None,
            Some(1536),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some(2048),
        ])
        .with_precision_and_scale(38, 0)
        .unwrap(),
    );
    let rows = [
        Value,
        Value,
        error(
            RANGE,
            "Value out of range: '170141183460469231731687303715884105728B'",
        ),
        Value,
        error(
            RANGE,
            "Value out of range: '100000000000000000000000000000000000000B' ('100000000000000000000000000000000000000B')",
        ),
        error(
            RANGE,
            "Value out of range: '170141183460469231731687303715884105727.9B' ('170141183460469231731687303715884105727B')",
        ),
        error(
            RANGE,
            "Value out of range: '166153499473114484112975882535043072kB'",
        ),
        error(
            RANGE,
            "Value out of range: '340282366920938463463374607431768211456B'",
        ),
        error(
            INVALID,
            "Invalid data size: '340282366920938463463374607431768211456xB'",
        ),
        error(
            RANGE,
            "Value out of range: '99999999999999999999999999999999999999YB'",
        ),
        error(INVALID, "Invalid data size: '1KB'"),
        SqlNull,
        Value,
    ];
    let output = FunctionValueType::new(DataType::Decimal128(38, 0), true);
    for name in PARSERS {
        for array in [
            Arc::new(StringArray::from(inputs.to_vec())) as ArrayRef,
            Arc::new(StringViewArray::from(inputs.to_vec())),
        ] {
            let args = arguments(std::slice::from_ref(&array));
            let call = CallCase::scalar(name, catalogue(), CallBinding::User(name), &args);
            let runtime = [EvaluatedArgument::Column(&array)];
            let mut case =
                ScalarCase::new(call, rows.len(), &runtime, &output, Some(&values), &rows);
            case.additional_selection = Some(&[0, 1, 3, 11, 12]);
            case.broadcast_sources = &[(0, 2)];
            let report = check_scalar(&case).unwrap();
            for prepared in [report.pair.fresh(), report.pair.frozen()] {
                let kernel = instance(prepared.prepared());
                assert!(kernel.permits_selected_row_reuse());
                assert!(kernel.supports_scalar_broadcast(0));
                assert!(!kernel.supports_scalar_broadcast(1));
            }
        }
    }
}

#[test]
fn parsers_recognize_only_exact_units_and_bmp_digits() {
    let samples = [
        ("0B", 0),
        (".9B", 0),
        ("01.5kB", 1536),
        ("1.B", 1),
        ("1.1234kB", 1150),
        ("١.٥kB", 1536),
        ("१२.५MB", 13_107_200),
        ("1GB", 1 << 30),
        ("1TB", 1 << 40),
        ("1PB", 1 << 50),
        ("1EB", 1 << 60),
        ("1ZB", 1 << 70),
        ("1YB", 1 << 80),
        (".0009765624999999999999999999999999999999kB", 0),
        (".0009765625000000000000000000000000000000kB", 1),
        ("0000000000000000000000000000000000000000001B", 1),
    ];
    let invalid = [
        "",
        "B",
        ".B",
        "1..2B",
        "1",
        "1k",
        "1KB",
        "1kb",
        "1KIB",
        "1 B",
        "-1B",
        "+1B",
        "1e3B",
        "𝟙B",
        "99999999999999999999999999999999999999999999.BB",
    ];
    let diagnostics = invalid.map(|v| format!("Invalid data size: '{v}'"));
    for name in PARSERS {
        let valid = Arc::new(StringArray::from_iter_values(
            samples.iter().map(|(text, _)| text),
        ));
        check(
            name,
            &[valid],
            decimal(samples.iter().map(|(_, bytes)| *bytes).collect(), 38, 0),
            true,
            &vec![Value; samples.len()],
        );
        let rows = diagnostics
            .iter()
            .map(|message| error(INVALID, message))
            .collect::<Vec<_>>();
        let expected = Arc::new(
            Decimal128Array::from(vec![None; invalid.len()])
                .with_precision_and_scale(38, 0)
                .unwrap(),
        );
        check(
            name,
            &[Arc::new(StringViewArray::from(invalid.to_vec()))],
            expected,
            true,
            &rows,
        );
    }
}

#[test]
fn wide_input_cancellation_is_fatal_and_keeps_the_original_cause() {
    struct Cancel;
    impl KernelEvaluationControl for Cancel {
        fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
            if units == novarocks_functions::MAX_UNOBSERVED_KERNEL_WORK {
                return Err(KernelFailure::Cancelled);
            }
            Ok(())
        }
        fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
            panic!("parsing must not wait")
        }
    }
    let digits = "0".repeat(novarocks_functions::MAX_UNOBSERVED_KERNEL_WORK as usize);
    let text = Arc::new(StringArray::from(vec![format!("0.{digits}7YB")])) as ArrayRef;
    for name in PARSERS {
        let mut kernel = prepare(name, &arguments(std::slice::from_ref(&text)));
        let input = [EvaluatedArgument::Column(&text)];
        assert!(matches!(
            kernel.evaluate(Selection::all(1), &input, &Cancel),
            Err(KernelFailure::Cancelled)
        ));
        assert!(matches!(
            kernel.evaluate(Selection::all(1), &input, &Control),
            Err(KernelFailure::InstanceFailed)
        ));
    }
}

#[test]
fn from_base_checks_signed_limits_prefixes_and_unicode_digits() {
    let texts = [
        Some("١٠"),
        Some("0xff"),
        Some("Ｆｆ"),
        Some("Ｚ"),
        Some("-8000000000000000"),
        Some("+7fffffffffffffff"),
        Some("9223372036854775808"),
        Some("-9223372036854775809"),
        Some("𝟙"),
        Some(" 1"),
        None,
        Some("1"),
        Some("1"),
    ];
    let radix = Arc::new(Int64Array::from(vec![
        Some(2),
        Some(16),
        Some(16),
        Some(36),
        Some(16),
        Some(16),
        Some(10),
        Some(10),
        Some(10),
        Some(10),
        Some(1),
        None,
        Some(1),
    ])) as ArrayRef;
    let expected = Arc::new(Int64Array::from(vec![
        Some(2),
        None,
        Some(255),
        Some(35),
        Some(i64::MIN),
        Some(i64::MAX),
        None,
        None,
        None,
        None,
        None,
        None,
        None,
    ])) as ArrayRef;
    let rows = [
        Value,
        error(INVALID, "Not a valid base-16 number: 0xff"),
        Value,
        Value,
        Value,
        Value,
        error(INVALID, "Not a valid base-10 number: 9223372036854775808"),
        error(INVALID, "Not a valid base-10 number: -9223372036854775809"),
        error(INVALID, "Not a valid base-10 number: 𝟙"),
        error(INVALID, "Not a valid base-10 number:  1"),
        SqlNull,
        SqlNull,
        error(INVALID, "Radix must be between 2 and 36"),
    ];
    for text in [
        Arc::new(StringArray::from(texts.to_vec())) as ArrayRef,
        Arc::new(StringViewArray::from(texts.to_vec())),
    ] {
        check(
            "from_base",
            &[text, radix.clone()],
            expected.clone(),
            true,
            &rows,
        );
    }
}

#[test]
fn bar_preserves_reset_spaces_and_two_or_three_digit_ansi_colors() {
    let percentages = Arc::new(Float64Array::from(vec![
        Some(0.5),
        Some(1.0),
        Some(1.0),
        None,
        Some(0.0),
    ]));
    let widths = Arc::new(Int64Array::from(vec![6, 1, -1, 1, 1]));
    let expected = Arc::new(StringViewArray::from(vec![
        Some("\x1b[38;5;196m█\x1b[38;5;208m█\x1b[38;5;220m█\x1b[0m   "),
        Some("\x1b[38;5;16m█\x1b[0m"),
        Some("\x1b[0m"),
        None,
        Some("\x1b[0m "),
    ]));
    check(
        "bar",
        &[percentages, widths],
        expected,
        true,
        &[Value, Value, Value, SqlNull, Value],
    );
}

#[test]
fn bucket_validates_each_bound_and_preserves_descending_wrapping() {
    for (first, second, expected) in [
        (0.0, 10.0, vec![0, 1, 2, 5, 6]),
        (10.0, 0.0, vec![6, 5, 4, 1, 0]),
    ] {
        check(
            "width_bucket",
            &[
                Arc::new(Float64Array::from(vec![-1.0, 0.0, 2.0, 9.999, 10.0])),
                Arc::new(Float64Array::from(vec![first; 5])),
                Arc::new(Float64Array::from(vec![second; 5])),
                Arc::new(Int64Array::from(vec![5; 5])),
            ],
            Arc::new(Int64Array::from(expected)),
            false,
            &[Value, Value, Value, Value, Value],
        );
    }
    let values = Arc::new(Float64Array::from(vec![
        Some(-1.0),
        Some(0.0),
        Some(2.0),
        Some(10.0),
        Some(f64::NAN),
        None,
        Some(5.0),
        Some(-1.0),
        Some(0.0),
        Some(0.0),
        Some(0.0),
    ]));
    let first = Arc::new(Float64Array::from(vec![
        0.0,
        0.0,
        10.0,
        0.0,
        0.0,
        0.0,
        0.0,
        10.0,
        f64::INFINITY,
        0.0,
        1.0,
    ]));
    let second = Arc::new(Float64Array::from(vec![
        10.0,
        10.0,
        0.0,
        10.0,
        10.0,
        10.0,
        10.0,
        0.0,
        1.0,
        f64::NAN,
        1.0,
    ]));
    let counts = Arc::new(Int64Array::from(vec![
        5,
        5,
        5,
        i64::MAX,
        5,
        5,
        0,
        i64::MAX,
        5,
        5,
        5,
    ]));
    let expected = Arc::new(Int64Array::from(vec![
        Some(0),
        Some(1),
        Some(4),
        None,
        None,
        None,
        None,
        Some(i64::MIN),
        None,
        None,
        None,
    ]));
    check(
        "width_bucket",
        &[values, first, second, counts],
        expected,
        true,
        &[
            Value,
            Value,
            Value,
            error(
                DataFailureReason::NumericOutOfRange,
                "width_bucket result exceeds BIGINT",
            ),
            error(INVALID, "operand must not be NaN"),
            SqlNull,
            error(INVALID, "bucketCount must be greater than 0"),
            Value,
            error(INVALID, "first bound must be finite"),
            error(INVALID, "second bound must be finite"),
            error(INVALID, "bounds cannot equal each other"),
        ],
    );
}

#[test]
fn format_number_keeps_signed_precision_and_double_saturation() {
    let samples = [
        (i64::MIN, "-9223.37Q"),
        (-999999, "-1000K"),
        (-12345, "-12.35K"),
        (-10500, "-10.5K"),
        (-1125, "-1.13K"),
        (-1015, "-1.01K"),
        (-1005, "-1K"),
        (-999, "-999"),
        (0, "0"),
        (1005, "1K"),
        (1015, "1.01K"),
        (1125, "1.13K"),
        (9995, "9.99K"),
        (9999, "10K"),
        (10000, "10K"),
        (12345, "12.3K"),
        (99950, "100K"),
        (999499, "999K"),
        (999500, "1000K"),
        (1000000, "1M"),
        (1000000000, "1B"),
        (1000000000000, "1T"),
        (1000000000000000, "1Q"),
        (i64::MAX, "9223Q"),
    ];
    let input = Arc::new(Int64Array::from_iter_values(samples.iter().map(|v| v.0)));
    let expected = Arc::new(StringViewArray::from_iter_values(
        samples.iter().map(|v| v.1),
    ));
    check(
        "format_number",
        &[input],
        expected,
        true,
        &vec![Value; samples.len()],
    );
    let floats = Arc::new(Float64Array::from(vec![
        Some(f64::NEG_INFINITY),
        Some(f64::INFINITY),
        Some(f64::NAN),
        Some(-0.0),
        Some(-999.999),
        Some(1005.99),
        Some(-1e40),
        Some(1e40),
        None,
    ]));
    let expected = Arc::new(StringViewArray::from(vec![
        Some("-9223.37Q"),
        Some("9223Q"),
        Some("0"),
        Some("0"),
        Some("-999"),
        Some("1K"),
        Some("-9223.37Q"),
        Some("9223Q"),
        None,
    ]));
    check(
        "format_number",
        &[floats],
        expected,
        true,
        &[
            Value, Value, Value, Value, Value, Value, Value, Value, SqlNull,
        ],
    );
}

#[test]
fn radix_format_keeps_the_declared_width_and_the_full_signed_minimum() {
    let values: ArrayRef = Arc::new(Int64Array::from(vec![
        Some(i64::MIN),
        Some(9),
        Some(-31),
        Some(35),
        Some(0),
        Some(1),
        None,
    ]));
    let radixes: ArrayRef = Arc::new(Int64Array::from(vec![2, 1, 16, 36, 2, 37, 1]));
    let argument_types = [
        FunctionArgument::Value {
            value_type: FunctionValueType::new(DataType::Int64, true),
            constant: None,
        },
        FunctionArgument::Value {
            value_type: FunctionValueType::new(DataType::Int64, false),
            constant: None,
        },
    ];
    let mut instance = prepare("to_base", &argument_types);
    let output_type = instance.contract().result_type();
    let ValueKind::BoundedCharacter(character) = output_type.value_type().kind() else {
        panic!("to_base must bind a bounded character type");
    };
    assert_eq!(character.kind(), CharacterKind::Varchar);
    assert_eq!(character.length(), 64);
    assert_eq!(output_type.data_type(), &DataType::Utf8View);

    let input = [
        EvaluatedArgument::Column(&values),
        EvaluatedArgument::Column(&radixes),
    ];
    let selection = Selection::try_sparse(7, &[0, 2, 3, 4, 5, 6]).unwrap();
    let result = instance.evaluate(selection, &input, &Control).unwrap();
    let values = result
        .values()
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    let signed_minimum = format!("-1{}", "0".repeat(63));
    assert_eq!(
        values.iter().collect::<Vec<_>>(),
        [
            Some(signed_minimum.as_str()),
            Some("-1f"),
            Some("z"),
            Some("0"),
            None,
            None
        ]
    );
    assert_eq!(result.errors().len(), 1);
    assert_eq!(result.errors()[0].selected_ordinal(), 4);
    assert_eq!(
        result.errors()[0].reason(),
        DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT)
    );
}
#[test]
fn radix_conversion_stops_at_the_first_control_refusal() {
    use novarocks_functions::{KernelFailure, radix::Radix};
    let base = Radix::new(10).unwrap();
    let mut calls = 0;
    assert!(matches!(
        base.parse("0000000000000000001", || {
            calls += 1;
            if calls == 3 {
                Err(KernelFailure::Cancelled)
            } else {
                Ok(())
            }
        }),
        Err(KernelFailure::Cancelled)
    ));
    assert_eq!(calls, 3);
    assert!(matches!(
        base.format(i64::MIN, &mut [0; 65], || Err(
            KernelFailure::DeadlineExceeded
        )),
        Err(KernelFailure::DeadlineExceeded)
    ));
}
#[test]
fn radix_bits_and_numeric_text_publish_exact_signatures() {
    let catalog = catalogue();
    let expected = BTreeSet::from([
        ("bit_count", "bigint, bigint", "bigint"),
        ("to_base", "bigint, bigint", "varchar(64)"),
        ("from_base", "varchar(x), bigint", "bigint"),
        ("parse_data_size", "varchar(x)", "decimal(38,0)"),
        ("parse_presto_data_size", "varchar(x)", "decimal(38,0)"),
        ("format_number", "bigint", "varchar"),
        ("format_number", "double", "varchar"),
    ]);
    let mut actual = BTreeSet::new();
    for row in catalog
        .public_function_overloads()
        .filter(|row| expected.iter().any(|(name, _, _)| row.name == *name))
    {
        assert_eq!(row.kind, FunctionKind::Scalar);
        assert!(row.deterministic);
        assert!(actual.insert((row.name, row.argument_types, row.return_type)));
    }
    assert_eq!(actual, expected);
}

#[test]
fn public_bar_rejects_an_impossible_view_without_expansion() {
    use novarocks_functions::authoring::row::{FailureClass, FailureProjection};
    let values = [
        Arc::new(Float64Array::from(vec![0.0, 1.0])) as ArrayRef,
        Arc::new(Int64Array::from(vec![i64::MAX; 2])),
    ];
    let runtime = values.each_ref().map(EvaluatedArgument::Column);
    for row in [0, 1] {
        let mut instance = prepare("bar", &arguments(&values));
        let rows = [row];
        let selection = Selection::try_sparse(2, &rows).unwrap();
        let failure = instance
            .evaluate(selection, &runtime, &Control)
            .unwrap_err();
        assert_eq!(failure.failure_fact().class(), FailureClass::Representation);
    }
}
