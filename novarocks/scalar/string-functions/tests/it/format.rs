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
use arrow_array::{Decimal128Array, NullArray, StructArray};
use arrow_schema::Field;
use novarocks_functions::{
    FunctionId, KernelFailure, PreparedPureKernel, ScalarEvaluationInstance, Selection,
    testkit::{CompileRecorder, CountingAllocator, EvaluationRecorder, Injection},
};
use novarocks_scalar_types::{
    SemanticParameterRef as Ref, SemanticParameterValue as Param, SemanticParameters,
    TemporalLocale,
};
use std::borrow::Cow;

fn inputs(templates: Column, fields: Vec<Column>) -> [Column; 2] {
    let schema = fields
        .iter()
        .enumerate()
        .map(|(i, c)| Field::new(format!("f{i}"), c.1.data_type().clone(), true))
        .collect::<Vec<_>>();
    let storage = ValueTypeStorageLifetime::pure();
    let children = fields
        .iter()
        .enumerate()
        .map(|(i, c)| {
            novarocks_scalar_types::ValueField::new(
                format!("f{i}"),
                c.0.value_type().clone(),
                storage.clone(),
            )
        })
        .collect();
    let ty = ValueTypeRef::try_new(ValueKind::Struct(children), false, storage.clone()).unwrap();
    let row = StructArray::new(
        schema.into(),
        fields.into_iter().map(|c| c.1).collect(),
        None,
    );
    [
        templates,
        Column(
            FunctionValueType::try_from_value(
                ty,
                ValueLayout::try_new(row.data_type(), storage).unwrap(),
            )
            .unwrap(),
            Arc::new(row),
        ),
    ]
}

fn case(args: &[FunctionArgument], locale: TemporalLocale) -> CallCase<'_> {
    static ID: LazyLock<FunctionId> =
        LazyLock::new(|| FunctionId::try_new("builtin.scalar/__format/v1").unwrap());
    let mut call = CallCase::scalar("__format", catalogue(), CallBinding::Trusted(&ID), args);
    call.environment = &[Ref::STATEMENT_LOCALE];
    call.parameters = Cow::Owned(
        SemanticParameters::try_new([(Ref::STATEMENT_LOCALE.id, Param::Locale(locale))]).unwrap(),
    );
    call
}

fn verify(inputs: [Column; 2], expected: Column, locale: TemporalLocale) {
    let args = arguments(&inputs);
    let runtime = inputs.each_ref().map(|v| EvaluatedArgument::Column(&v.1));
    let rows = [
        ExpectedRow::Value,
        ExpectedRow::Value,
        ExpectedRow::Value,
        ExpectedRow::Value,
        ExpectedRow::SqlNull,
    ];
    let test = ScalarCase::new(
        case(&args, locale),
        5,
        &runtime,
        &expected.0,
        Some(&expected.1),
        &rows,
    );
    check_scalar(&test).unwrap();
}

fn decimal(raw: i128, scale: i8) -> Column {
    column(
        Decimal128Array::from(rows(raw))
            .with_precision_and_scale(18, scale)
            .unwrap(),
    )
}

#[test]
fn format_reuses_arguments_and_observes_row_local_indices() {
    let template = column(StringViewArray::from(vec![
        Some("%2$s %03d %<d %s %%"),
        Some("%s-%<d %2$S"),
        Some("%% %2$s %d%n"),
        Some("%2$s%1$d"),
        None,
    ]));
    let expected = column(StringViewArray::from(vec![
        Some("A 007 7 A %"),
        Some("7-7 A"),
        Some("% A 7\n"),
        Some("A7"),
        None,
    ]));
    verify(
        inputs(template, vec![int(7), text("A")]),
        expected,
        TemporalLocale::English,
    );
}

#[test]
fn format_fields_follow_java_width_rounding_and_locale() {
    for (template, input, expected) in [
        ("%b/%<s/%<04d", column(NullArray::new(5)), "false/null/null"),
        ("%b/%<B", boolean(false), "false/FALSE"),
        (
            "%05d %<o %<#x %<X",
            big(-7),
            "-0007 1777777777777777777771 0xfffffffffffffff9 FFFFFFFFFFFFFFF9",
        ),
        (
            "%.2f/%<.2e/%<.4g/%<s",
            decimal(12500, 4),
            "1.25/1.25e+00/1.250/1.2500",
        ),
        (
            "%+.2f/%<a/%<E/%<G",
            double(-0.0),
            "-0.00/-0x0.0p0/-0.000000E+00/-0.00000",
        ),
        ("%a/%<.1A/%<s", real(1.2), "0x1.333334p0/0X1.3P0/1.2"),
        (
            "%s",
            double(80_241_618_952_346.0 + 0.125),
            "8.024161895234612E13",
        ),
        ("%s", double(f64::from_bits(1)), "4.9E-324"),
        ("%s", real(f32::from_bits(1)), "1.4E-45"),
        ("%.2f", double(1.005), "1.01"),
        ("%.2f", decimal(-1235, 3), "-1.24"),
        ("%S/%<.2s/%<.3s", text("ß😎"), "SS😎/ß?/ß😎"),
        ("%s/%<e", decimal(0, 2), "0.00/0.000000e-02"),
    ] {
        verify(
            inputs(text(template), vec![input]),
            text(expected),
            TemporalLocale::English,
        );
    }
    verify(
        inputs(text("%,.2f"), vec![decimal(123456750, 2)]),
        text("1\u{202f}234\u{202f}567,50"),
        TemporalLocale::French,
    );
}

#[test]
fn format_bad_specifiers_are_row_failures_before_emission() {
    use novarocks_functions::{
        DataFailureReason, authoring::row::kernel_reason::INVALID_FUNCTION_ARGUMENT,
    };
    for (template, message) in [
        ("%0$s", "Argument indices start at one"),
        ("%<s", "No previous argument"),
        ("%--s", "Duplicate flag"),
        ("%+ d", "Invalid flags, width or precision"),
        ("%2147483648d", "Format component is out of range"),
        ("%2$s", "Missing format argument"),
        ("%2$s%q", "Unknown conversion"),
        ("%d", "Conversion does not match argument type"),
        ("%tA", "Conversion does not match argument type"),
        ("%c", "Conversion does not match argument type"),
        ("%tq", "Unknown date conversion"),
    ] {
        let input = inputs(text(template), vec![decimal(15, 1)]);
        let args = arguments(&input);
        let runtime = input.each_ref().map(|v| EvaluatedArgument::Column(&v.1));
        let at = if template == "%2$s%q" { 5 } else { 1 };
        let msg = format!("Invalid format string at byte {at}: {message}");
        let error = ExpectedRow::RowError {
            reason: DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
            message: &msg,
            public_diagnostic: None,
        };
        let rows = [
            error.clone(),
            error.clone(),
            error.clone(),
            error,
            ExpectedRow::SqlNull,
        ];
        check_scalar(&ScalarCase::new(
            case(&args, TemporalLocale::English),
            5,
            &runtime,
            &text("").0,
            None,
            &rows,
        ))
        .unwrap();
    }
}

#[test]
fn format_padding_checks_control_and_releases_row_scratch() {
    let input = inputs(text("%65536s"), vec![text("x")]);
    let args = arguments(&input);
    let call = case(&args, TemporalLocale::English);
    let control = CompileRecorder::new(None);
    let bound = call.bind(&control).unwrap();
    let PreparedPureKernel::Scalar(kernel) = call
        .prepare_fresh(&bound, &control)
        .unwrap()
        .into_prepared()
    else {
        panic!("scalar")
    };
    let host = Arc::new(CountingAllocator::new(16 * 1024 * 1024));
    let runtime = input.each_ref().map(|v| EvaluatedArgument::Column(&v.1));
    let run = |injection| {
        let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
            kernel.clone(),
            Some(host.clone()),
        )
        .unwrap();
        let control = EvaluationRecorder::new(false, injection);
        let result = instance.evaluate(Selection::try_sparse(5, &[2]).unwrap(), &runtime, &control);
        (result, control.snapshot())
    };
    let (first, trace) = run(None);
    assert!(first.unwrap().errors().is_empty());
    assert!(trace.events.len() > 8);
    let position = trace.events.len() / 2;
    let (cancelled, stop) = run(Some(Injection {
        position,
        cause: KernelFailure::Cancelled,
    }));
    assert!(matches!(cancelled, Err(KernelFailure::Cancelled)));
    assert!(stop.violation.is_none() && stop.matches_prefix(trace.prefix_at(position).unwrap()));
    assert!(run(None).0.unwrap().errors().is_empty());
    assert_eq!(host.outstanding(), 0);
}

#[test]
fn format_keeps_no_template_history_across_rows_or_batches() {
    fn measure(templates: Vec<&str>, value: Column) -> usize {
        let input = inputs(column(StringViewArray::from(templates)), vec![value]);
        let args = arguments(&input);
        let call = case(&args, TemporalLocale::English);
        let control = CompileRecorder::new(None);
        let bound = call.bind(&control).unwrap();
        let PreparedPureKernel::Scalar(kernel) = call
            .prepare_fresh(&bound, &control)
            .unwrap()
            .into_prepared()
        else {
            panic!("scalar")
        };
        let host = Arc::new(CountingAllocator::new(1024 * 1024));
        let runtime = input.each_ref().map(|v| EvaluatedArgument::Column(&v.1));
        let mut instance =
            ScalarEvaluationInstance::instantiate_with_allocator(kernel, Some(host.clone()))
                .unwrap();
        let initial = host.outstanding();
        for _ in 0..2 {
            let result = instance
                .evaluate(
                    Selection::all(5),
                    &runtime,
                    &EvaluationRecorder::new(false, None),
                )
                .unwrap();
            assert!(result.errors().is_empty());
            drop(result);
            assert_eq!(host.outstanding(), initial);
        }
        drop(instance);
        assert_eq!(host.outstanding(), 0);
        let (reserved, refunded) = host.reservation_totals();
        assert_eq!(reserved, refunded);
        reserved
    }
    let fixed = measure(vec!["a%d"; 5], int(7));
    let varying = measure(vec!["a%d", "b%d", "c%d", "d%d", "e%d"], int(7));
    assert_eq!(fixed, varying);
    for pattern in ["%s", "%1$s %1$tc %1$tZ %1$tT %1$tz %1$tQ"] {
        let value = temporal(
            TemporalValue::TimestampWithTimeZone {
                instant: TemporalMicros::whole_micros(1_710_054_000_000_000),
                zone: TimeZoneKey::parse("America/New_York").unwrap(),
            },
            TemporalType::TimestampWithTimeZone(P::PICOSECONDS),
        );
        measure(vec![pattern; 5], value);
    }
}

use novarocks_scalar_types::{
    TemporalCarrier, TemporalMicros, TemporalPrecision as P, TemporalType, TemporalValue,
    TimeZoneKey,
};

fn temporal(value: TemporalValue, ty: TemporalType) -> Column {
    let storage = ValueTypeStorageLifetime::pure();
    let value_type = ValueTypeRef::try_new(ValueKind::Temporal(ty), true, storage.clone()).unwrap();
    let layout = ValueLayout::try_new(&ty.carrier(), storage).unwrap();
    let mut binary = arrow_array::builder::FixedSizeBinaryBuilder::new(match ty.carrier() {
        DataType::FixedSizeBinary(n) => n,
        DataType::Int64 => {
            return Column(
                FunctionValueType::try_from_value(value_type, layout).unwrap(),
                match value.to_carrier(ty).unwrap() {
                    TemporalCarrier::I64(n) => Arc::new(Int64Array::from(rows(n))),
                    _ => panic!("Expected time"),
                },
            );
        }
        _ => panic!("Expected high precision timestamp"),
    });
    for val in rows(value) {
        match val.map(|v| v.to_carrier(ty).unwrap()) {
            Some(TemporalCarrier::Wide(raw)) => binary.append_value(raw).unwrap(),
            Some(TemporalCarrier::ZonedTimestamp(raw)) => binary.append_value(raw).unwrap(),
            None => binary.append_null(),
            _ => panic!("Expected timestamp"),
        }
    }
    Column(
        FunctionValueType::try_from_value(value_type, layout).unwrap(),
        Arc::new(binary.finish()),
    )
}

#[test]
fn format_java_object_hash_and_padded_character() {
    for (template, input, expected) in [
        ("[%s][%<4.2s][%<h]", fixed("A", 3), "[A  ][  A ][f801]"),
        ("[%s][%<.3s][%<h]", fixed("🧐", 3), "[🧐  ][🧐 ][658d04d2]"),
        ("%h/%<.4H", double(f64::NAN), "7ff80000/7FF8"),
        ("%h", real(f32::NEG_INFINITY), "ff800000"),
        ("%h", double(-0.0), "80000000"),
        ("%h", decimal(-1200, 2), "ffff6eb2"),
        ("%h", big(i64::MAX), "80000000"),
        ("%h", boolean(true), "4cf"),
        (
            "%c/%<C/%<h/%<TF",
            column(NullArray::new(5)),
            "null/NULL/null/NULL",
        ),
    ] {
        verify(
            inputs(text(template), vec![input]),
            text(expected),
            TemporalLocale::English,
        );
    }
}

#[test]
fn format_distinguishes_local_fields_and_instant_fields() {
    let time = temporal(
        TemporalValue::Time(58_633_000_000_000_000),
        TemporalType::Time(P::PICOSECONDS),
    );
    let date = column(arrow_array::Date32Array::from(rows(13333)));
    verify(
        inputs(
            text("%1$tF %1$tA %1$tB %1$tj %1$h %2$s %2$tr %2$h"),
            vec![date, time],
        ),
        text("2006-07-04 Tuesday July 185 3eb1c4 16:17:13 04:17:13 PM 8f232f53"),
        TemporalLocale::English,
    );
    let local = |p| {
        temporal(
            TemporalValue::Timestamp(TemporalMicros::from_picos(p).unwrap()),
            TemporalType::Timestamp(P::PICOSECONDS),
        )
    };
    verify(
        inputs(
            text("%s %<tF %<tT %<h"),
            vec![local(-14_197_380_000_000_000_000)],
        ),
        text("1969-07-20T16:17 1969-07-20 16:17:00 887b6484"),
        TemporalLocale::English,
    );
    verify(
        inputs(text("%s/%<tN/%<tA"), vec![local(-500)]),
        text("1970-01-01T00:00/000000000/jeudi"),
        TemporalLocale::French,
    );
    verify(
        inputs(text("%s/%<tN/%<tA"), vec![local(-501)]),
        text("1969-12-31T23:59:59.999999999/999999999/星期三"),
        TemporalLocale::Chinese,
    );
    let zoned = |p, name| {
        temporal(
            TemporalValue::TimestampWithTimeZone {
                instant: TemporalMicros::from_picos(p).unwrap(),
                zone: TimeZoneKey::parse(name).unwrap(),
            },
            TemporalType::TimestampWithTimeZone(P::PICOSECONDS),
        )
    };
    for (p, name, expected) in [
        (
            -14_182_980_000_000_000_000,
            "America/New_York",
            "1969-07-20T16:17-04:00[America/New_York] Sun Jul 20 16:17:00 EDT 1969 -0400 -14182980 -14182980000 d8ba3139",
        ),
        (
            1_710_054_000_000_000_000_000 - 500,
            "America/New_York",
            "2024-03-10T03:00-04:00[America/New_York] Sun Mar 10 03:00:00 EDT 2024 -0400 1710054000 1710054000000 c2d7fca5",
        ),
        (
            -501,
            "+05:30",
            "1970-01-01T05:29:59.999999999+05:30 Thu Jan 01 05:29:59 +05:30 1970 +0530 -1 -1 bc8ca24",
        ),
        (
            0,
            "UTC",
            "1970-01-01T00:00Z[UTC] Thu Jan 01 00:00:00 UTC 1970 +0000 0 0 37dc61",
        ),
    ] {
        verify(
            inputs(text("%s %<tc %<tz %<ts %<tQ %<h"), vec![zoned(p, name)]),
            text(expected),
            TemporalLocale::English,
        );
    }
}

#[test]
fn format_long_uses_the_reference_calendar() {
    for (n, expected) in [
        (
            i64::MIN,
            "292269055-12-02 Sunday 336 16:47:04 -9223372036854775",
        ),
        (
            -12219292800001,
            "1582-10-04 Thursday 277 23:59:59 -12219292800",
        ),
        (
            -12219292800000,
            "1582-10-15 Friday 278 00:00:00 -12219292800",
        ),
        (-1, "1969-12-31 Wednesday 365 23:59:59 0"),
        (
            i64::MAX,
            "292278994-08-17 Sunday 229 07:12:55 9223372036854775",
        ),
    ] {
        verify(
            inputs(text("%tF %<tA %<tj %<tT %<ts"), vec![big(n)]),
            text(expected),
            TemporalLocale::English,
        );
    }
}
