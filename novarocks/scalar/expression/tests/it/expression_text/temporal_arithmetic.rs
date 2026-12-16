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

use super::*;
use arrow::array::FixedSizeBinaryArray;
use novarocks_expression::typing::temporal_function_value_type;
use novarocks_function_types::kernel_failure::{INVALID_FUNCTION_ARGUMENT, NUMERIC_OUT_OF_RANGE};
use novarocks_scalar_types::{
    StatementStartUtc, TemporalMicros, TemporalPrecision, TemporalType, TemporalValue, TimeZoneKey,
};

#[test]
fn temporal_arithmetic_keeps_exact_calendar_and_fractional_operators() {
    let functions = installed(&[&Numeric, &Temporal, &Conversion, &Legacy]);
    let parameters = parameters();
    let context = context(&functions, &parameters);
    for (sql, day) in [
        ("DATE '2024-01-31' + INTERVAL '1' MONTH", 19782),
        ("INTERVAL '-1' MONTH + DATE '2024-03-31'", 19782),
        ("DATE '1970-01-03' - INTERVAL '2' DAY", 0),
    ] {
        let result = constant(sql, &context);
        let days = result
            .batch
            .values
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap();
        assert_eq!(days.value(0), day, "{sql}");
    }

    let result = constant("INTERVAL '1' MINUTE + INTERVAL '2.003' SECOND", &context);
    let ty = result.batch.result_type.value_type().temporal().unwrap();
    let TemporalType::Interval(q) = ty else {
        panic!("exact interval result")
    };
    assert_eq!(q.start(), novarocks_scalar_types::IntervalField::Minute);
    assert_eq!(q.end(), novarocks_scalar_types::IntervalField::Second);
    assert_eq!(q.leading_precision(), 12);
    assert_eq!(q.fractional_precision(), TemporalPrecision::DEFAULT);
    let micros = result
        .batch
        .values
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(micros.value(0), 62_003_000);

    let result = constant(
        "TIMESTAMP '1969-12-31 23:59:59.9999' - TIMESTAMP '1970-01-01 00:00:00.0002'",
        &context,
    );
    let ty = result.batch.result_type.value_type().temporal().unwrap();
    let TemporalType::Interval(q) = ty else {
        panic!("datetime difference must be an interval")
    };
    assert_eq!(q.leading_precision(), 9);
    assert_eq!(q.fractional_precision(), TemporalPrecision::MICROSECONDS);
    let micros = result
        .batch
        .values
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(micros.value(0), -300);

    let result = constant(
        "TIMESTAMP '2024-01-01 23:59:59.999999999999' + INTERVAL '0.001' SECOND",
        &context,
    );
    let ty = TemporalType::Timestamp(TemporalPrecision::PICOSECONDS);
    assert_eq!(result.batch.result_type.value_type().temporal(), Some(ty));
    let values = result
        .batch
        .values
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .unwrap();
    assert_eq!(
        TemporalValue::from_fixed_carrier(ty, values.value(0)).unwrap(),
        TemporalValue::Timestamp(TemporalMicros::new(1_704_153_600_000_999, 999_999).unwrap()),
    );

    let result = constant("(DATE '2024-03-01' - DATE '2024-02-28') DAY", &context);
    let micros = result
        .batch
        .values
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(micros.value(0), 172_800_000_000);
}

#[test]
fn interval_assignment_casts_trim_trailing_fields_after_full_value_truncation() {
    let functions = installed(&[&Numeric, &Temporal, &Conversion, &Legacy]);
    let parameters = parameters();
    let context = context(&functions, &parameters);
    for (sql, expected) in [
        ("CAST(INTERVAL '25' HOUR AS INTERVAL DAY)", 86_400_000_000),
        (
            "CAST(INTERVAL '-86400.000000000001' SECOND(13, 12) AS INTERVAL DAY)",
            -86_400_000_000,
        ),
        (
            "CAST(INTERVAL '-86399.999999999999' SECOND(13, 12) AS INTERVAL DAY)",
            0,
        ),
        ("CAST(INTERVAL '90' SECOND AS INTERVAL MINUTE)", 60_000_000),
        (
            "CAST(INTERVAL '-0.500000000000' SECOND(2, 12) AS INTERVAL SECOND(2, 0))",
            0,
        ),
        (
            "(TIMESTAMP '2024-01-02 01:00:00' - TIMESTAMP '2024-01-01 00:00:00') DAY",
            86_400_000_000,
        ),
    ] {
        let result = constant(sql, &context);
        let micros = result
            .batch
            .values
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(micros.value(0), expected, "{sql}");
    }

    let result = constant("CAST(INTERVAL '-23' MONTH AS INTERVAL YEAR)", &context);
    let months = result
        .batch
        .values
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(months.value(0), -12);

    let sql = "CAST(INTERVAL '999.5' SECOND AS INTERVAL SECOND(3, 0))";
    let unit = compile(sql, &[], &context);
    let checked = evaluate(&unit, &batch(&[], vec![]));
    assert_eq!(checked.batch.errors.len(), 1);
    assert_eq!(
        checked.batch.errors[0].reason(),
        DataFailureReason::Domain(NUMERIC_OUT_OF_RANGE)
    );
}

#[test]
fn single_field_interval_numeric_casts_use_the_declared_unit_and_preserve_errors() {
    let functions = installed(&[&Numeric, &Temporal, &Conversion, &Legacy]);
    let parameters = parameters();
    let context = context(&functions, &parameters);
    for (sql, expected) in [
        (
            "CAST(INTERVAL '-0.999999999999' SECOND(4, 12) AS BIGINT)",
            0,
        ),
        ("CAST(INTERVAL '-11' HOUR AS BIGINT)", -11),
        ("CAST(-(INTERVAL '2' HOUR) AS BIGINT)", -2),
        ("CAST(CAST(12 AS INTERVAL SECOND(4, 12)) AS BIGINT)", 12),
        ("CAST(CAST(-2 AS INTERVAL YEAR) AS BIGINT)", -2),
        (
            "CAST(CAST(2147483648 AS INTERVAL SECOND(13, 6)) AS BIGINT)",
            2_147_483_648,
        ),
    ] {
        let result = constant(sql, &context);
        let values = result
            .batch
            .values
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.value(0), expected, "{sql}");
    }
    for sql in [
        "CAST(2 AS INTERVAL DAY TO SECOND)",
        "CAST(INTERVAL '1' DAY AS INTEGER)",
        "CAST(INTERVAL '2 00:00:00' DAY TO SECOND AS BIGINT)",
    ] {
        assert!(
            matches!(
                type_expression_text(sql, &[], &context, &HarnessControl),
                Err(TextError::Typing {
                    cause: TypingError::TypeMismatch(_),
                    ..
                })
            ),
            "{sql}"
        );
    }
    assert!(matches!(
        type_expression_text(
            "CAST(x AS INTERVAL MINUTE)",
            &[column("x", 5, DataType::Int16, false)],
            &context,
            &HarnessControl,
        ),
        Err(TextError::Typing {
            cause: TypingError::TypeMismatch(_),
            ..
        })
    ));
    let result = constant("TRY_CAST(100 AS INTERVAL SECOND(2, 0))", &context);
    assert!(result.batch.values.is_null(0));
    let unit = compile("CAST(100 AS INTERVAL SECOND(2, 0))", &[], &context);
    let checked = evaluate(&unit, &batch(&[], vec![]));
    assert_eq!(checked.batch.errors.len(), 1);
    assert_eq!(
        checked.batch.errors[0].reason(),
        DataFailureReason::Domain(NUMERIC_OUT_OF_RANGE)
    );
}

#[test]
fn datetime_subtraction_selects_exact_common_operands_using_the_frozen_zone() {
    let functions = installed(&[&Numeric, &Temporal, &Conversion, &Legacy]);
    let parameters = SemanticParameters::try_new([
        (
            SemanticParameterId::new(11),
            SemanticParameterValue::StatementStartUtc(
                StatementStartUtc::try_new(1_704_067_200, 0).unwrap(),
            ),
        ),
        (
            SemanticParameterId::new(21),
            SemanticParameterValue::TimeZone(TimeZoneKey::parse("Asia/Shanghai").unwrap()),
        ),
    ])
    .unwrap();
    let context = context(&functions, &parameters);
    for sql in [
        "TIMESTAMP '2024-01-01 08:00:00.000000000001' - TIMESTAMP '2024-01-01 00:00:00 UTC'",
        "TIME '08:00:00.000000000001' - TIME '00:00:00 +00:00'",
    ] {
        let result = constant(sql, &context);
        let ty = result.batch.result_type.value_type().temporal().unwrap();
        assert_eq!(ty.precision(), TemporalPrecision::PICOSECONDS);
        let durations = result
            .batch
            .values
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .unwrap();
        assert_eq!(
            TemporalValue::from_fixed_carrier(ty, durations.value(0)).unwrap(),
            TemporalValue::IntervalDayTime(TemporalMicros::new(0, 1).unwrap()),
            "{sql}"
        );
    }
    for (sql, microseconds) in [
        ("DATE '2024-01-02' - DATE '2024-01-01'", 86_400_000_000),
        (
            "DATE '2024-01-02' - TIMESTAMP '2024-01-01 12:00:00'",
            43_200_000_000,
        ),
        (
            "DATE '2024-01-02' - TIMESTAMP '2024-01-01 12:00:00 UTC'",
            14_400_000_000,
        ),
    ] {
        let result = constant(sql, &context);
        let values = result
            .batch
            .values
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.value(0), microseconds, "{sql}");
    }
}

#[test]
fn temporal_arithmetic_live_time_rows_and_typed_date_errors_follow_the_same_operator() {
    let functions = installed(&[&Numeric, &Temporal, &Conversion, &Legacy]);
    let parameters = parameters();
    let context = context(&functions, &parameters);
    let columns = [TextColumn {
        name: "t".into(),
        value: ValueId::new(5),
        value_type: temporal_function_value_type(
            TemporalType::Time(TemporalPrecision::PICOSECONDS),
            true,
        )
        .unwrap(),
    }];
    let unit = compile("t + INTERVAL '0.001' SECOND", &columns, &context);
    let rows = Int64Array::from(vec![Some(novarocks_scalar_types::PICOS_PER_DAY - 1), None]);
    let checked = evaluate(&unit, &batch(&columns, vec![Arc::new(rows)]));
    assert_compared(&checked, 1, 2);
    let output = checked
        .batch
        .values
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(output.value(0), 999_999_999);
    assert!(output.is_null(1));

    for sql in [
        "DATE '2024-01-31' + 1",
        "DATE '2024-01-31' - 1",
        "TIME '12:34:56' % 2",
        "INTERVAL '2' DAY % 2",
        "+(TIME '12:34:56')",
        "+(INTERVAL '2' DAY)",
    ] {
        assert!(matches!(
            type_expression_text(sql, &[], &context, &HarnessControl),
            Err(TextError::Typing {
                cause: TypingError::TypeMismatch(_),
                ..
            })
        ));
    }
    let unit = compile("DATE '2024-01-31' + INTERVAL '1' HOUR", &[], &context);
    let checked = evaluate(&unit, &batch(&[], vec![]));
    assert_eq!(checked.batch.errors.len(), 1);
    assert_eq!(
        checked.batch.errors[0].reason(),
        DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
    );
}

#[test]
fn temporal_date_add_keeps_month_end_and_actual_row_errors() {
    use novarocks_function_types::kernel_failure::NUMERIC_OUT_OF_RANGE;

    let functions = installed(&[&Numeric, &Temporal, &Conversion, &Legacy]);
    let parameters = parameters();
    let context = context(&functions, &parameters);
    let result = constant("date_add('MoNtH', 1, DATE '2024-01-31')", &context);
    let days = result
        .batch
        .values
        .as_any()
        .downcast_ref::<Date32Array>()
        .unwrap();
    assert_eq!(days.value(0), 19782);

    let rejected = compile("date_add('day', 1, DATE '+5881580-07-11')", &[], &context);
    let rows = evaluate(&rejected, &batch(&[], vec![]));
    assert_eq!(rows.batch.errors.len(), 1);
    assert_eq!(
        rows.batch.errors[0].reason(),
        DataFailureReason::Domain(NUMERIC_OUT_OF_RANGE)
    );

    let overflow = constant("TRY(date_add('day', 1, DATE '+5881580-07-11'))", &context);
    assert!(overflow.batch.values.is_null(0));
    let caught = constant("TRY(date_add('hour', 1, DATE '2024-01-31'))", &context);
    assert!(caught.batch.values.is_null(0));
    let unselected = constant(
        "CASE WHEN false THEN date_add('day', 1, DATE '+5881580-07-11') ELSE DATE '1970-01-01' END",
        &context,
    );
    let days = unselected
        .batch
        .values
        .as_any()
        .downcast_ref::<Date32Array>()
        .unwrap();
    assert_eq!(days.value(0), 0);
}

#[test]
fn calendar_difference_and_truncation_use_trino_units_and_precision() {
    use novarocks_function_types::kernel_failure::NUMERIC_OUT_OF_RANGE;

    let functions = installed(&[&Numeric, &Temporal, &Conversion, &Legacy]);
    let parameters = parameters();
    let context = context(&functions, &parameters);
    for (sql, expected) in [
        (
            "date_diff('month', DATE '2024-01-31', DATE '2024-02-29')",
            1,
        ),
        ("date_diff('day', DATE '2024-03-01', DATE '2024-02-28')", -2),
        (
            "date_diff('millisecond', TIMESTAMP '1969-12-31 23:59:59.9999', TIMESTAMP '1970-01-01 00:00:00.0001')",
            1,
        ),
        (
            "date_diff('hour', TIME '00:00:00+02:00', TIME '01:00:00+00:00')",
            -21,
        ),
        (
            "date_diff('day', DATE '2024-03-09', TIMESTAMP '2024-03-10 01:00:00.1234')",
            1,
        ),
    ] {
        let result = constant(sql, &context);
        let values = result
            .batch
            .values
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.value(0), expected, "{sql}");
    }

    let rejected = constant(
        "TRY(date_trunc('microsecond', TIMESTAMP '1970-01-01 00:00:00.000000000001'))",
        &context,
    );
    assert!(rejected.batch.values.is_null(0));

    for sql in [
        "date_trunc('week', DATE '-5877641-06-23')",
        "last_day_of_month(DATE '+5881580-07-11')",
    ] {
        let caught = constant(&format!("TRY({sql})"), &context);
        assert!(caught.batch.values.is_null(0), "{sql}");
        let unit = compile(sql, &[], &context);
        let checked = evaluate(&unit, &batch(&[], vec![]));
        assert_eq!(checked.batch.errors.len(), 1, "{sql}");
        assert_eq!(
            checked.batch.errors[0].reason(),
            DataFailureReason::Domain(NUMERIC_OUT_OF_RANGE),
            "{sql}"
        );
    }
}

#[test]
fn extract_preserves_field_domain_binding_and_interval_capability() {
    let functions = installed(&[&Numeric, &Temporal, &Conversion, &Legacy]);
    let parameters = parameters();
    let context = context(&functions, &parameters);
    for (sql, expected) in [
        ("EXTRACT(YOW FROM DATE '2021-01-01')", 2020),
        ("EXTRACT(WEEK FROM DATE '2021-01-01')", 53),
        ("EXTRACT(DOW FROM DATE '2021-01-03')", 7),
        ("day_of_year(DATE '2024-03-01')", 61),
        ("hour(TIME '13:54:11')", 13),
        ("EXTRACT(TIMEZONE_MINUTE FROM TIME '02:00:00-03:45')", -45),
        ("year(INTERVAL '25' MONTH)", 2),
        ("hour(INTERVAL '36' HOUR)", 36),
        ("EXTRACT(HOUR FROM INTERVAL '36' HOUR)", 36),
        (
            "EXTRACT(SECOND FROM INTERVAL '-0 23:59:59.999999999999' DAY TO SECOND(12))",
            -59,
        ),
        (
            "EXTRACT(MONTH FROM TIMESTAMP '2024-03-01 00:15:00+13:00')",
            3,
        ),
    ] {
        let result = constant(sql, &context);
        let values = result
            .batch
            .values
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.value(0), expected, "{sql}");
    }
    for sql in [
        "EXTRACT(HOUR FROM DATE '2024-01-01')",
        "EXTRACT(HOUR FROM INTERVAL '1500' MINUTE)",
        "EXTRACT(YEAR FROM INTERVAL '25' MONTH)",
        "EXTRACT(DAY_OF_MONTH FROM INTERVAL '1' DAY)",
    ] {
        assert!(
            matches!(
                type_expression_text(sql, &[], &context, &HarnessControl),
                Err(TextError::Typing {
                    cause: TypingError::TypeMismatch(_),
                    ..
                })
            ),
            "{sql}"
        );
    }
    for sql in [
        "hour(INTERVAL '36' HOUR)",
        "EXTRACT(HOUR FROM INTERVAL '36' HOUR)",
    ] {
        let typed = compile(sql, &[], &context);
        assert!(
            typed.unit().definitions().iter().any(|definition| matches!(
                &definition.kind,
                ExprKind::FunctionCall { function, .. }
                    if function.overload.as_str() == "builtin.scalar/hour/(interval-dt<q>)->i64"
            )),
            "{sql}"
        );
    }
}

#[test]
fn date_projection_reuses_the_exact_date_conversion() {
    let functions = installed(&[&Numeric, &Temporal, &Conversion, &Legacy]);
    let parameters = parameters();
    let context = context(&functions, &parameters);
    for sql in [
        "date(' 2024-2-29 ')",
        "date(DATE '2024-02-29')",
        "date(TIMESTAMP '2024-02-29 00:15:00+13:00')",
        "date(TIMESTAMP '2024-02-29 23:30:00.9999')",
    ] {
        let result = constant(sql, &context);
        let values = result
            .batch
            .values
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap();
        assert_eq!(values.value(0), 19782, "{sql}");
    }
    assert!(
        constant("TRY(date('2024-02-30'))", &context)
            .batch
            .values
            .is_null(0)
    );
}

#[test]
fn selected_calendar_patterns_and_zone_names_keep_their_original_view_types() {
    use arrow::array::StringViewArray;
    use novarocks_scalar_types::FunctionValueType;

    let functions = installed(&[&Numeric, &Temporal, &Conversion, &Legacy]);
    let parameters = parameters();
    let context = context(&functions, &parameters);
    let columns = [("v", 0), ("p", 1)].map(|(name, value)| TextColumn {
        name: name.into(),
        value: ValueId::new(value),
        value_type: FunctionValueType::new(DataType::Utf8View, true),
    });
    let rows = batch(
        &columns,
        vec![
            Arc::new(StringViewArray::from(vec![
                Some("1970-01-02"),
                Some("invalid date"),
                None,
            ])),
            Arc::new(StringViewArray::from(vec![
                Some("%Y-%m-%d"),
                Some("%Y-%m-%d"),
                None,
            ])),
        ],
    );
    let parse = compile("date_parse(v, p)", &columns, &context);
    let parsed = evaluate(&parse, &rows);
    assert_eq!(parsed.batch.errors.len(), 1);
    assert_eq!(parsed.batch.errors[0].selected_ordinal(), 1);
    let values = parsed
        .batch
        .values
        .as_any()
        .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
        .unwrap();
    assert_eq!(
        values.iter().collect::<Vec<_>>(),
        [Some(86_400_000_000), None, None]
    );

    let format = compile(
        "date_format(TIMESTAMP '1970-01-02 00:00:00', p)",
        &columns,
        &context,
    );
    let rendered = evaluate(&format, &rows);
    assert!(rendered.batch.errors.is_empty());
    assert_eq!(rendered.batch.result_type.data_type(), &DataType::Utf8View);
    let values = rendered
        .batch
        .values
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    assert_eq!(
        values.iter().collect::<Vec<_>>(),
        [Some("1970-01-02"), Some("1970-01-02"), None]
    );

    let timestamp = temporal_function_value_type(
        TemporalType::Timestamp(TemporalPrecision::MICROSECONDS),
        false,
    )
    .unwrap();
    let (syntax, _, result) =
        novarocks_expression::typing::at_zone_syntax(&timestamp, Some(&columns[0].value_type))
            .unwrap();
    assert_eq!(
        syntax,
        novarocks_expression::typing::TemporalSyntax::AtTimestampName
    );
    assert_eq!(
        result.value_type().temporal(),
        Some(TemporalType::TimestampWithTimeZone(
            TemporalPrecision::MICROSECONDS
        ))
    );
    let zone = compile(
        "with_timezone(TIMESTAMP '1970-01-02 00:00:00', v)",
        &columns,
        &context,
    );
    let zones = batch(
        &columns,
        vec![
            Arc::new(StringViewArray::from(vec![
                Some("UTC"),
                Some("Unknown zone"),
                None,
            ])),
            Arc::new(StringViewArray::from(vec![None::<&str>; 3])),
        ],
    );
    let zoned = evaluate(&zone, &zones);
    assert_eq!(zoned.batch.errors.len(), 1);
    assert_eq!(zoned.batch.errors[0].selected_ordinal(), 1);
    assert!(matches!(
        zoned.batch.result_type.value_type().temporal(),
        Some(TemporalType::TimestampWithTimeZone(_))
    ));
    assert!(zoned.batch.values.is_valid(0));
    assert!(zoned.batch.values.is_null(2));
}

#[test]
fn date_format_defaults_to_view_for_null_and_offset_backed_patterns() {
    let functions = installed(&[&Numeric, &Temporal, &Conversion, &Legacy]);
    let parameters = parameters();
    let context = context(&functions, &parameters);
    let empty = constant(
        "date_format(TIMESTAMP '1970-01-02 00:00:00', NULL)",
        &context,
    );
    assert_eq!(empty.batch.result_type.data_type(), &DataType::Utf8View);
    assert_eq!(empty.batch.values.data_type(), &DataType::Utf8View);
    assert!(empty.batch.values.is_null(0));

    let columns = [column("p", 0, DataType::Utf8, true)];
    let input = batch(
        &columns,
        vec![Arc::new(StringArray::from(vec![Some("%Y-%m-%d"), None]))],
    );
    let original = evaluate(
        &compile(
            "date_format(TIMESTAMP '1970-01-02 00:00:00', p)",
            &columns,
            &context,
        ),
        &input,
    );
    assert!(original.batch.errors.is_empty());
    assert_eq!(original.batch.result_type.data_type(), &DataType::Utf8View);
    let values = original
        .batch
        .values
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    assert_eq!(
        values.iter().collect::<Vec<_>>(),
        [Some("1970-01-02"), None]
    );
}

#[test]
fn arithmetic_freezes_qualified_intervals_and_converts_only_selected_operands() {
    use novarocks_functions::{FunctionArgumentType, signature::render_value_type};
    use novarocks_scalar_types::OperatorFunction::{Add, Divide, Multiply};
    let functions = installed(&[&Numeric, &Temporal, &Conversion, &Legacy]);
    let parameters = parameters();
    let context = context(&functions, &parameters);
    // Written literals keep their leading width. Unknown operands and
    // arithmetic results use the maximum leading precision of the start field.
    let literal = "interval day(1)";
    let day = "interval day(9)";
    let ds = "interval day(9) to second(6)";
    let ym = "interval year(9) to month";
    for (sql, operator, formals, result, null) in [
        (
            "INTERVAL '1' DAY / NULL",
            Divide,
            [literal, "double"],
            day,
            true,
        ),
        (
            "INTERVAL '1' DAY / CAST(NULL AS INTEGER)",
            Divide,
            [literal, "double"],
            day,
            true,
        ),
        (
            "INTERVAL '1' DAY * DECIMAL '2.5'",
            Multiply,
            [literal, "double"],
            day,
            false,
        ),
        (
            "DECIMAL '2.5' * INTERVAL '1' DAY",
            Multiply,
            ["double", literal],
            day,
            false,
        ),
        ("NULL + INTERVAL '1' DAY", Add, [ds, literal], ds, true),
        ("INTERVAL '1' DAY + NULL", Add, [literal, ds], ds, true),
        (
            "NULL + INTERVAL '1' YEAR",
            Add,
            [ym, "interval year(1)"],
            ym,
            true,
        ),
        (
            "INTERVAL '1' YEAR + NULL",
            Add,
            ["interval year(1)", ym],
            ym,
            true,
        ),
        (
            "TIMESTAMP '2024-02-09 00:00:00.123' + INTERVAL '1' DAY",
            Add,
            ["timestamp(3)", "interval day(1) to second(0)"],
            "timestamp(3)",
            false,
        ),
        (
            "TIMESTAMP '2024-02-09 00:00:00.123' + INTERVAL '1 00:00:00' DAY TO SECOND",
            Add,
            ["timestamp(3)", "interval day(1) to second(6)"],
            "timestamp(6)",
            false,
        ),
    ] {
        let expr = compile(sql, &[], &context);
        let root = expr
            .unit()
            .definition(expr.unit().roots()[0].definition)
            .unwrap();
        let ExprKind::FunctionCall { function, .. } = &root.kind else {
            panic!("expected arithmetic call for {sql}")
        };
        assert_eq!(function.function_id, operator.function_id(), "{sql}");
        let actual = function
            .argument_types
            .iter()
            .map(|arg| {
                let FunctionArgumentType::Value(ty) = arg else {
                    panic!("expected value")
                };
                render_value_type(ty)
            })
            .collect::<Vec<_>>();
        assert_eq!(actual, formals, "{sql}");
        assert_eq!(render_value_type(&root.ty), result, "{sql}");
        let checked = evaluate(&expr, &batch(&[], vec![]));
        assert!(checked.batch.errors.is_empty(), "{sql}");
        assert_eq!(checked.batch.values.is_null(0), null, "{sql}");
    }
}

#[test]
fn ambiguous_temporal_arithmetic_reports_the_original_types_and_candidate_results() {
    use novarocks_functions::FunctionBindingError;
    let functions = installed(&[&Numeric, &Temporal, &Conversion, &Legacy]);
    let parameters = parameters();
    let context = context(&functions, &parameters);
    let ds = "interval day(1) to second(6)";
    let ym = "interval year(1) to month";
    for (sql, types, expected) in [
        (
            "NULL + INTERVAL '1 00:00:00' DAY TO SECOND",
            ["unknown", ds],
            ["date", "time(", "timestamp("].as_slice(),
        ),
        (
            "INTERVAL '1 00:00:00' DAY TO SECOND + NULL",
            [ds, "unknown"],
            &["date", "time(", "timestamp("],
        ),
        (
            "NULL + INTERVAL '1-0' YEAR TO MONTH",
            ["unknown", ym],
            &["date", "timestamp("],
        ),
        (
            "INTERVAL '1-0' YEAR TO MONTH + NULL",
            [ym, "unknown"],
            &["date", "timestamp("],
        ),
        (
            "TIMESTAMP '2024-02-09 00:00:00.123' + NULL",
            ["timestamp(3)", "unknown"],
            &["timestamp(3)", "timestamp(6)"],
        ),
    ] {
        let Err(TextError::Typing {
            cause:
                TypingError::Binding(FunctionBindingError::AmbiguousOverload {
                    arguments,
                    candidates,
                }),
            span,
        }) = type_expression_text(sql, &[], &context, &HarnessControl)
        else {
            panic!("expected ambiguity for {sql}")
        };
        assert_eq!(&sql[span.start()..span.end()], sql);
        assert_eq!(&*arguments, types, "{sql}");
        let results = candidates
            .iter()
            .map(|c| c.split_once(" -> ").unwrap().1)
            .collect::<Vec<_>>();
        for required in expected {
            assert!(
                results.iter().any(|r| r.starts_with(required)),
                "{sql}: {candidates:?}"
            );
        }
        if types.contains(&ym) {
            assert!(!results.iter().any(|r| r.starts_with("time(")), "{sql}");
        }
    }
}
