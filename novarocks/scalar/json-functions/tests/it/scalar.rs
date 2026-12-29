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
use arrow_array::{
    BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, TimestampMicrosecondArray, builder::FixedSizeBinaryBuilder,
};
use novarocks_functions::{FunctionBindingError, FunctionBindingRequest, FunctionKind};
use novarocks_scalar_types::{
    CharacterKind, CharacterType, Number, TemporalCarrier, TemporalMicros, TemporalPrecision,
    TemporalType, TemporalValue, TimeZoneKey, ValueKind, ValueLayout, ValueTypeRef,
    ValueTypeStorageLifetime,
};

fn declared(kind: ValueKind, layout: DataType) -> FunctionValueType {
    let storage = ValueTypeStorageLifetime::pure();
    FunctionValueType::try_from_value(
        ValueTypeRef::try_new(kind, false, storage.clone()).unwrap(),
        ValueLayout::try_new(&layout, storage).unwrap(),
    )
    .unwrap()
}

fn scalar(ty: FunctionValueType, values: ArrayRef, expected: &str) {
    let (result, errors) = unary(JsonFunction::Scalar, ty, &values);
    assert!(errors.is_empty());
    assert_eq!(texts(&result), [Some(expected.to_owned())]);
}

#[test]
fn scalar_signatures_are_distinct_and_only_public_names_are_visible() {
    let visible = catalog().public_function_overloads().collect::<Vec<_>>();
    assert_eq!(visible.len(), 39);
    let mut extract = visible
        .iter()
        .filter(|entry| entry.name == "json_extract")
        .map(|entry| (entry.argument_types, entry.return_type))
        .collect::<Vec<_>>();
    extract.sort_unstable();
    assert_eq!(
        extract,
        [("json, jsonpath", "json"), ("varchar(x), jsonpath", "json")]
    );
    let scalars = visible
        .iter()
        .filter(|entry| entry.name == "json_scalar")
        .collect::<Vec<_>>();
    let expected = [
        "unknown",
        "boolean",
        "tinyint",
        "smallint",
        "integer",
        "bigint",
        "real",
        "double",
        "decimal(p,s)",
        "number",
        "varchar(x)",
        "char(x)",
        "date",
        "time(p)",
        "time(p) with time zone",
        "timestamp(p)",
        "timestamp(p) with time zone",
    ];
    assert_eq!(scalars.len(), expected.len());
    let mut ids = std::collections::HashSet::new();
    for argument in expected {
        let entry = scalars
            .iter()
            .find(|entry| entry.argument_types == argument)
            .unwrap();
        assert_eq!(entry.return_type, "json");
        assert!(ids.insert(entry.overload_id.as_str()));
    }
    assert!(
        visible
            .iter()
            .any(|e| e.name == "json_parse" && e.argument_types == "varchar(x)")
    );
    assert!(
        visible
            .iter()
            .any(|e| e.name == "json_format" && e.argument_types == "json")
    );
    let args = arguments(&[ty(DataType::Utf8)]);
    let control = CompileRecorder::new(None);
    let call = CallCase::scalar(
        "json_parse",
        catalog(),
        CallBinding::User("json_parse"),
        &args,
    );
    let mut bound = call.bind(&control).unwrap();
    let fresh = call.prepare_fresh(&bound, &control).unwrap();
    Arc::make_mut(&mut bound.selected).result_type =
        FunctionResultType::Scalar(ty(DataType::LargeBinary));
    assert!(
        call.prepare_frozen(&bound, fresh.call_contract().effects(), &control)
            .is_err()
    );
}

#[test]
fn scalar_numeric_and_character_inputs_preserve_domain_width_and_scale() {
    let values: Vec<(ArrayRef, &str)> = vec![
        (Arc::new(BooleanArray::from(vec![true])), "true"),
        (Arc::new(Int8Array::from(vec![-128])), "-128"),
        (Arc::new(Int16Array::from(vec![32767])), "32767"),
        (Arc::new(Int32Array::from(vec![-2147483648])), "-2147483648"),
        (
            Arc::new(Int64Array::from(vec![i64::MAX])),
            "9223372036854775807",
        ),
        (Arc::new(Float32Array::from(vec![1.25])), "1.25"),
        (Arc::new(Float64Array::from(vec![f64::NAN])), r#""NaN""#),
        (Arc::new(Date32Array::from(vec![19782])), r#""2024-02-29""#),
        (Arc::new(StringArray::from(vec!["雪"])), r#""雪""#),
        (
            Arc::new(
                Decimal128Array::from(vec![12300])
                    .with_precision_and_scale(38, 2)
                    .unwrap(),
            ),
            "123.00",
        ),
        (
            Arc::new(
                Decimal128Array::from(vec![9])
                    .with_precision_and_scale(1, 0)
                    .unwrap(),
            ),
            "9",
        ),
    ];
    for (input, expected) in values {
        scalar(
            FunctionValueType::new(input.data_type().clone(), false),
            input,
            expected,
        );
    }
    for (kind, expected) in [
        (CharacterKind::Char, r#""雪  ""#),
        (CharacterKind::Varchar, r#""雪""#),
    ] {
        let ty = declared(
            ValueKind::BoundedCharacter(CharacterType::new(kind, 3).unwrap()),
            DataType::Utf8View,
        );
        scalar(ty, Arc::new(StringViewArray::from(vec!["雪"])), expected);
    }
    let value = "100000000000000000000000000000000000000000000001"
        .parse::<Number>()
        .unwrap();
    scalar(
        FunctionValueType::try_with_logical_type(
            DataType::LargeBinary,
            false,
            ValueLogicalType::Number,
        )
        .unwrap(),
        Arc::new(LargeBinaryArray::from(vec![value.as_bytes()])),
        "100000000000000000000000000000000000000000000001",
    );
    for invalid in [
        ty(DataType::Decimal128(38, -1)),
        ty(DataType::Decimal256(39, 0)),
        ty(DataType::LargeBinary),
        json(true),
        ty(DataType::Binary),
    ] {
        rejects(JsonFunction::Scalar, &[invalid]);
    }
}

fn fixed(bytes: &[u8]) -> ArrayRef {
    let mut builder = FixedSizeBinaryBuilder::new(bytes.len() as i32);
    builder.append_value(bytes).unwrap();
    Arc::new(builder.finish())
}

#[test]
fn clocks_and_timestamps_keep_precisions_and_offsets() {
    let p = TemporalPrecision::PICOSECONDS;
    let millis = TemporalPrecision::new(3).unwrap();
    let values = [
        (
            TemporalType::Time(p),
            TemporalValue::Time(123456789123),
            r#""00:00:00.123456789123""#,
        ),
        (
            TemporalType::TimeWithTimeZone(p),
            TemporalValue::TimeWithTimeZone {
                picos: 123456789123,
                offset_minutes: 330,
            },
            r#""00:00:00.123456789123+05:30""#,
        ),
        (
            TemporalType::Timestamp(millis),
            TemporalValue::Timestamp(TemporalMicros::whole_micros(-877000)),
            r#""1969-12-31 23:59:59.123""#,
        ),
        (
            TemporalType::Timestamp(p),
            TemporalValue::Timestamp(TemporalMicros::from_picos(123456789123).unwrap()),
            r#""1970-01-01 00:00:00.123456789123""#,
        ),
        (
            TemporalType::TimestampWithTimeZone(p),
            TemporalValue::TimestampWithTimeZone {
                instant: TemporalMicros::from_picos(1_727_755_200_123_456_789_123).unwrap(),
                zone: TimeZoneKey::parse("America/New_York").unwrap(),
            },
            r#""2024-10-01 00:00:00.123456789123 America/New_York""#,
        ),
    ];
    for (time, value, expected) in values {
        let input: ArrayRef = match value.to_carrier(time).unwrap() {
            TemporalCarrier::I64(v) => Arc::new(Int64Array::from(vec![v])),
            TemporalCarrier::TimestampMicros(v) => {
                Arc::new(TimestampMicrosecondArray::from(vec![v]))
            }
            TemporalCarrier::Wide(v) => fixed(&v),
            TemporalCarrier::ZonedTime(v) => fixed(&v),
            TemporalCarrier::ZonedTimestamp(v) => fixed(&v),
            TemporalCarrier::I32(_) => unreachable!(),
        };
        scalar(
            declared(ValueKind::Temporal(time), time.carrier()),
            input,
            expected,
        );
    }
}

#[test]
fn unknown_and_typed_null_never_become_json_null() {
    for op in [JsonFunction::Scalar, JsonFunction::Parse] {
        for input in [
            Arc::new(NullArray::new(4)) as ArrayRef,
            Arc::new(StringArray::from(vec![None::<&str>; 4])),
        ] {
            let kernel = prepared(op, &[ty(input.data_type().clone())], None);
            for rows in [&[1, 3][..], &[]] {
                let (result, errors) = evaluate(
                    kernel.clone(),
                    Selection::try_sparse(4, rows).unwrap(),
                    &[EvaluatedArgument::Column(&input)],
                );
                assert_eq!(result.null_count(), rows.len());
                assert!(errors.is_empty());
            }
        }
    }
    let parsed = parse(vec![Some("null"), None]);
    let values = parsed.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
    assert_eq!(values.value(0), [2, 32]);
    assert!(values.is_null(1));
}

#[test]
fn parse_preserves_sparse_compact_errors_and_original_host_custody() {
    let full: ArrayRef = Arc::new(
        StringArray::from(vec![
            Some("guard"),
            Some("{bad"),
            None,
            Some("null"),
            Some("[1,2]"),
            Some("guard"),
        ])
        .slice(1, 4),
    );
    let selection = Selection::try_sparse(4, &[0, 2, 3]).unwrap();
    let compact = SelectedValues::try_new(
        selection,
        &DataType::Utf8,
        Arc::new(StringArray::from(vec!["{bad", "null", "[1,2]"])),
        Box::default(),
    )
    .unwrap();
    let kernel = prepared(JsonFunction::Parse, &[ty(DataType::Utf8)], None);
    for arg in [
        EvaluatedArgument::Column(&full),
        EvaluatedArgument::SelectedColumn(&compact),
    ] {
        let budget = host();
        let mut call = ScalarEvaluationInstance::instantiate_with_allocator(
            kernel.clone(),
            Some(budget.clone()),
        )
        .unwrap();
        let args = [arg];
        let out = call
            .evaluate_checked(selection, &args, &EvaluationRecorder::new(false, None))
            .unwrap();
        assert_eq!(
            texts(out.values()),
            [None, Some("null".into()), Some("[1,2]".into())]
        );
        assert_eq!(out.errors().len(), 1);
        assert_eq!(
            out.errors()[0].reason(),
            DataFailureReason::Domain(kernel_reason::INVALID_FUNCTION_ARGUMENT)
        );
        assert_eq!(out.errors()[0].selected_ordinal(), 0);
        let alias = out.values().slice(1, 2);
        drop(out);
        drop(call);
        assert!(budget.outstanding() > 0);
        drop(alias);
        assert_eq!(budget.outstanding(), 0);
    }
    let budget = Arc::new(CountingAllocator::new(0));
    let mut call =
        ScalarEvaluationInstance::instantiate_with_allocator(kernel.clone(), Some(budget.clone()))
            .unwrap();
    let input: ArrayRef = Arc::new(StringArray::from(vec![format!("[{}0]", "1,".repeat(4096))]));
    let args = [EvaluatedArgument::Column(&input)];
    assert!(matches!(
        call.evaluate(
            Selection::all(1),
            &args,
            &EvaluationRecorder::new(false, None)
        ),
        Err(KernelFailure::ResourceExhausted)
    ));
    assert_eq!(budget.outstanding(), 0);
    check_cancel(kernel, &args);
}

#[test]
fn tolerant_read_preserves_original_refusals_at_each_observation() {
    let op = JsonFunction::ReadText {
        null_on_error: true,
    };
    let kernel = prepared(op, &[ty(DataType::Utf8)], None);
    let input: ArrayRef = Arc::new(StringArray::from(vec![
        Some("{bad"),
        Some(r#"{"b":[1,2],"a":"é"}"#),
        None,
    ]));
    let args = [EvaluatedArgument::Column(&input)];
    let budget = host();
    let run = |injection| {
        let mut call = ScalarEvaluationInstance::instantiate_with_allocator(
            kernel.clone(),
            Some(budget.clone()),
        )
        .unwrap();
        let recorder = EvaluationRecorder::new(false, injection);
        let result = call
            .evaluate_checked(Selection::all(3), &args, &recorder)
            .map(|values| values.values().null_count());
        if result.is_err() {
            assert_eq!(
                call.evaluate(Selection::all(3), &args, &recorder)
                    .unwrap_err(),
                KernelFailure::InstanceFailed
            );
        }
        drop(call);
        assert_eq!(budget.outstanding(), 0);
        (result, recorder.snapshot())
    };
    let (result, trace) = run(None);
    assert_eq!(result.unwrap(), 2);
    for cause in
        novarocks_functions::testkit::callback_causes(["invalid", "internal", "operational"])
    {
        for position in trace.injectable_positions() {
            let (result, stopped) = run(Some(Injection {
                position,
                cause: cause.clone(),
            }));
            assert_eq!(result.unwrap_err(), cause);
            assert!(stopped.violation.is_none());
            assert!(stopped.matches_prefix(trace.prefix_at(position).unwrap()));
        }
    }
}

#[test]
fn json_path_results_cannot_be_declared_non_null() {
    let arguments = arguments(&[json(false), ty(DataType::Utf8)]);
    for (name, result) in [
        ("__json_path_exists", DataType::Boolean),
        ("__json_path_query", DataType::Utf8View),
        ("__json_path_value", DataType::Int64),
    ] {
        let bind = |nullable| {
            let returning = FunctionValueType::new(result.clone(), nullable);
            catalog()
                .metadata()
                .resolve_bound_trusted(
                    name,
                    FunctionKind::Scalar,
                    FunctionBindingRequest {
                        arguments: &arguments,
                        logical_argument_count: arguments.len(),
                        expected_result_type: Some(&returning),
                    },
                    &CompileRecorder::new(None),
                )
                .map(|bound| bound.selected.result_type)
        };
        assert_eq!(
            bind(true).unwrap(),
            FunctionResultType::Scalar(ty(result.clone())),
            "{name}"
        );
        assert!(
            matches!(bind(false), Err(FunctionBindingError::InvalidBinding(_))),
            "{name}"
        );
    }
}
