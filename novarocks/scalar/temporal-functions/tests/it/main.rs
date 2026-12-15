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

mod arithmetic;

use std::sync::Arc;

use arrow_array::{
    ArrayRef, Date32Array, Int32Array, Int64Array, TimestampMicrosecondArray,
    builder::FixedSizeBinaryBuilder,
};
use arrow_schema::DataType;
use novarocks_functions::{
    DataFailureReason, EngineFunctionCatalogBuilder, EvaluatedArgument, FunctionArgument,
    FunctionArgumentType, FunctionBundleContributor, FunctionResultType, FunctionValueType,
    PureEngineFunctionCatalog,
    authoring::{Signature, TypeSpec, row::kernel_reason::DATE_RESULT_OUT_OF_RANGE},
    temporal_value::date_epoch_day,
    testkit::{
        CallBinding, CallCase, CompileRecorder,
        scalar::{ExpectedRow, ScalarCase, check_scalar},
    },
};
use novarocks_scalar_types::{
    TemporalCarrier, TemporalMicros, TemporalPrecision, TemporalType, TemporalValue, TimeZoneKey,
    ValueKind, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime,
};
use novarocks_temporal_functions::TemporalFunctions;

const NAME: &str = "last_day_of_month";

fn catalogue() -> PureEngineFunctionCatalog {
    let mut builder = EngineFunctionCatalogBuilder::new();
    TemporalFunctions.contribute(&mut builder).unwrap();
    install(builder)
}

fn install(builder: EngineFunctionCatalogBuilder) -> PureEngineFunctionCatalog {
    let metadata = builder.seal_bound().unwrap();

    let mut builder = EngineFunctionCatalogBuilder::new();
    for definition in metadata.definitions() {
        builder.register(definition.clone()).unwrap();
    }
    builder
        .seal_checked_pure(metadata.checked_pure_installations())
        .unwrap()
}

fn argument(ty: FunctionValueType) -> [FunctionArgument; 1] {
    [FunctionArgument::Value {
        value_type: ty,
        constant: None,
    }]
}

#[test]
fn bare_null_selects_date_and_date_result_tracks_input_nullability() {
    let catalog = catalogue();
    let cases = [
        (FunctionValueType::new(DataType::Null, true), true),
        (FunctionValueType::new(DataType::Date32, false), false),
    ];
    for (input, nullable) in cases {
        let arguments = argument(input);
        let call = CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &arguments);
        let bound = call.bind(&CompileRecorder::new(None)).unwrap();
        let date = FunctionValueType::new(DataType::Date32, nullable);
        assert_eq!(
            bound.function_id.as_str(),
            "builtin.scalar/last_day_of_month/v1"
        );
        assert_eq!(
            bound.selected.overload.as_str(),
            "builtin.scalar/last_day_of_month/(date)->date"
        );
        assert_eq!(
            bound.selected.argument_types.as_ref(),
            &[FunctionArgumentType::Value(date.clone())]
        );
        assert_eq!(bound.selected.result_type, FunctionResultType::Scalar(date));
    }
}

#[test]
fn dates_keep_leap_months_nulls_and_the_original_sparse_error() {
    let date = FunctionValueType::new(DataType::Date32, true);
    let input: ArrayRef = Arc::new(Date32Array::from(vec![
        Some(day(2024, 2, 9)),
        Some(day(2023, 2, 9)),
        None,
        Some(i32::MAX), // 5881580-07-11
        None,
    ]));
    let expected: ArrayRef = Arc::new(Date32Array::from(vec![
        Some(day(2024, 2, 29)),
        Some(day(2023, 2, 28)),
        None,
        None,
        None,
    ]));
    let rows = [
        ExpectedRow::Value,
        ExpectedRow::Value,
        ExpectedRow::SqlNull,
        ExpectedRow::RowError {
            reason: DataFailureReason::Domain(DATE_RESULT_OUT_OF_RANGE),
            message: "Day ordinal 2147483667 exceeds the range for DATE",
            public_diagnostic: None,
        },
        ExpectedRow::SqlNull,
    ];
    let catalog = catalogue();
    let arguments = argument(date.clone());
    let call = CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &arguments);
    let runtime = [EvaluatedArgument::Column(&input)];
    let mut case = ScalarCase::new(call, rows.len(), &runtime, &date, Some(&expected), &rows);
    case.additional_selection = Some(&[0, 2, 3, 4]);
    check_scalar(&case).unwrap();
}

#[test]
fn timestamps_keep_precision_and_use_civil_months_on_both_sides_of_epoch() {
    let catalog = catalogue();
    for precision in [
        TemporalPrecision::WHOLE_SECONDS,
        TemporalPrecision::DEFAULT,
        TemporalPrecision::PICOSECONDS,
    ] {
        let ty = TemporalType::Timestamp(precision);
        let value = |year, month, day, seconds| {
            Some(TemporalValue::Timestamp(instant(
                year, month, day, seconds, precision,
            )))
        };
        check_timestamp(
            &catalog,
            TypeSpec::Timestamp("p"),
            ty,
            [
                value(2024, 2, 29, 86_399),
                value(2023, 2, 9, 0),
                value(1969, 12, 31, 86_399),
                None,
            ],
            [
                Some(day(2024, 2, 29)),
                Some(day(2023, 2, 28)),
                Some(-1),
                None,
            ],
        );
    }
}

#[test]
fn zoned_timestamps_use_the_local_month_and_keep_the_exact_month_start() {
    let catalog = catalogue();
    for precision in [
        TemporalPrecision::WHOLE_SECONDS,
        TemporalPrecision::DEFAULT,
        TemporalPrecision::PICOSECONDS,
    ] {
        let ty = TemporalType::TimestampWithTimeZone(precision);
        let value = |year, month, day, seconds, zone| {
            Some(TemporalValue::TimestampWithTimeZone {
                instant: instant(year, month, day, seconds, precision),
                zone: TimeZoneKey::parse(zone).unwrap(),
            })
        };
        check_timestamp(
            &catalog,
            TypeSpec::TimestampWithTimeZone("p"),
            ty,
            [
                // Still February in Los Angeles.
                value(2024, 3, 1, 1_800, "America/Los_Angeles"),
                // Local midnight begins March; the next ceiling is April.
                value(2024, 3, 1, 28_800, "America/Los_Angeles"),
                // Already March in Tokyo.
                value(2023, 2, 28, 57_600, "Asia/Tokyo"),
                None,
            ],
            [
                Some(day(2024, 2, 29)),
                Some(day(2024, 3, 31)),
                Some(day(2023, 3, 31)),
                None,
            ],
        );
    }
}

fn check_timestamp(
    catalog: &PureEngineFunctionCatalog,
    signature: TypeSpec,
    ty: TemporalType,
    input: [Option<TemporalValue>; 4],
    expected: [Option<i32>; 4],
) {
    let value_type = temporal_type(ty);
    let arguments = argument(value_type.clone());
    let call = CallCase::scalar(NAME, catalog, CallBinding::User(NAME), &arguments);
    let bound = call.bind(&CompileRecorder::new(None)).unwrap();
    let signature = Signature::new(vec![signature], TypeSpec::Date);
    let expected_overload = format!("builtin.scalar/{NAME}/{}", signature.canonical());
    assert_eq!(bound.selected.overload.as_str(), expected_overload);
    assert_eq!(
        bound.selected.argument_types.as_ref(),
        &[FunctionArgumentType::Value(value_type)]
    );

    let actual = temporal_array(input, ty);
    let expected: ArrayRef = Arc::new(Date32Array::from(expected.to_vec()));
    let result = FunctionValueType::new(DataType::Date32, true);
    let rows = [
        ExpectedRow::Value,
        ExpectedRow::Value,
        ExpectedRow::Value,
        ExpectedRow::SqlNull,
    ];
    let runtime = [EvaluatedArgument::Column(&actual)];
    let mut case = ScalarCase::new(call, rows.len(), &runtime, &result, Some(&expected), &rows);
    case.additional_selection = Some(&[0, 2, 3]);
    check_scalar(&case).unwrap();
}

fn temporal_array<const N: usize>(
    values: [Option<TemporalValue>; N],
    ty: TemporalType,
) -> ArrayRef {
    let values = values
        .into_iter()
        .map(|value| value.map(|value| value.to_carrier(ty).unwrap()));
    match ty.carrier() {
        DataType::Int32 => Arc::new(Int32Array::from_iter(values.map(|value| {
            value.map(|carrier| match carrier {
                TemporalCarrier::I32(n) => n,
                _ => panic!("expected i32 carrier"),
            })
        }))),
        DataType::Int64 => Arc::new(Int64Array::from_iter(values.map(|value| {
            value.map(|carrier| match carrier {
                TemporalCarrier::I64(n) => n,
                _ => panic!("expected i64 carrier"),
            })
        }))),
        DataType::Timestamp(_, _) => {
            Arc::new(TimestampMicrosecondArray::from_iter(values.map(|value| {
                value.map(|carrier| {
                    let TemporalCarrier::TimestampMicros(micros) = carrier else {
                        panic!("expected short timestamp carrier");
                    };
                    micros
                })
            })))
        }
        DataType::FixedSizeBinary(width) => {
            let mut builder = FixedSizeBinaryBuilder::new(width);
            for value in values {
                match value {
                    None => builder.append_null(),
                    Some(TemporalCarrier::ZonedTime(raw)) => builder.append_value(raw).unwrap(),
                    Some(TemporalCarrier::Wide(raw)) => builder.append_value(raw).unwrap(),
                    Some(TemporalCarrier::ZonedTimestamp(raw)) => {
                        builder.append_value(raw).unwrap()
                    }
                    Some(other) => panic!("unexpected temporal carrier: {other:?}"),
                }
            }
            Arc::new(builder.finish())
        }
        other => panic!("unexpected temporal layout: {other:?}"),
    }
}

fn temporal_type(temporal: TemporalType) -> FunctionValueType {
    let storage = ValueTypeStorageLifetime::pure();
    let ty = ValueTypeRef::try_new(ValueKind::Temporal(temporal), true, storage.clone()).unwrap();
    let layout = ValueLayout::try_new(&temporal.carrier(), storage).unwrap();
    FunctionValueType::try_from_value(ty, layout).unwrap()
}

fn day(year: i64, month: i64, day: i64) -> i32 {
    date_epoch_day(year, month, day).unwrap()
}

fn instant(
    year: i64,
    month: i64,
    date: i64,
    seconds: i64,
    precision: TemporalPrecision,
) -> TemporalMicros {
    let micros = (i64::from(day(year, month, date)) * 86_400 + seconds) * 1_000_000;
    let fraction = u32::from(precision == TemporalPrecision::PICOSECONDS);
    TemporalMicros::new(micros, fraction).unwrap()
}

#[cfg(novarocks_dev_controls)]
mod calendar;
#[cfg(novarocks_dev_controls)]
mod cases;
#[cfg(novarocks_dev_controls)]
mod context;
