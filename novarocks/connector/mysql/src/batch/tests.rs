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
use crate::config::tests::{column, parse};
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, Date32Array, Decimal128Array, FixedSizeBinaryArray,
    Int32Array, Int64Array, LargeBinaryArray, StringViewArray,
};
use arrow_schema::DataType;
use novarocks_functions::json_value;
use novarocks_scalar_types::{
    Number, TemporalCarrier, TemporalMicros, TemporalPrecision, TemporalType, TemporalValue,
    TimeZoneKey, ValueKind, ValueLogicalType,
};
use std::sync::Arc;

fn bind(column: &Column, array: &dyn Array, i: usize) -> Result<Value, Error> {
    column.parameter(array, i, SessionOffset(480), &mut RowWork::new(None))
}

fn existing(kind: &str, declaration: &str) -> Column {
    let config = parse(&[]).unwrap();
    Column::existing(
        column(kind, declaration)
            .bind(config.types, &config.forced, false)
            .unwrap()
            .unwrap(),
    )
}

#[test]
fn bind_only_the_supplied_columns_and_append_the_writer_id() {
    let batch = RecordBatch::try_from_iter([
        (
            "body",
            Arc::new(StringViewArray::from(vec![Some("a';中"), None])) as ArrayRef,
        ),
        ("id", Arc::new(Int32Array::from(vec![7, 9])) as ArrayRef),
    ])
    .unwrap();
    let columns = [Column::new(ValueKind::String), existing("int", "int")];
    let row = |i| {
        parameters(
            &columns,
            &batch,
            i,
            SessionOffset(0),
            -73,
            &mut RowWork::new(None),
        )
        .unwrap()
    };
    assert_eq!(
        row(0),
        [Value::from("a';中"), Value::Int(7), Value::Int(-73)]
    );
    assert_eq!(row(1), [Value::NULL, Value::Int(9), Value::Int(-73)]);
}

#[test]
fn forced_text_allows_bound_null_and_only_new_text_accepts_the_value() {
    let original = column("int", "int")
        .bind(parse(&[]).unwrap().types, &["int".into()].into(), false)
        .unwrap()
        .unwrap();
    let target = Column::existing(original);
    let text = StringViewArray::from(vec![Some("123"), None]);
    assert!(bind(&target, &text, 0).is_err());
    assert_eq!(bind(&target, &text, 1).unwrap(), Value::NULL);
    assert_eq!(
        bind(&Column::new(ValueKind::String), &text, 0).unwrap(),
        Value::from("123")
    );
}

#[test]
fn exact_numeric_values_do_not_round_trip_through_floating_point() {
    let unsigned = existing("bigint", "bigint unsigned");
    let max = i128::from(u64::MAX);
    let numbers = Decimal128Array::from(vec![max, max + 1, -1])
        .with_precision_and_scale(20, 0)
        .unwrap();
    assert_eq!(bind(&unsigned, &numbers, 0).unwrap(), Value::UInt(u64::MAX));
    for i in [1, 2] {
        assert!(bind(&unsigned, &numbers, i).is_err());
    }
    let decimal = Column::new(ValueKind::Scalar(DataType::Decimal128(38, 5)));
    let values = Decimal128Array::from(vec![-17, 1234567890123456789012345])
        .with_precision_and_scale(38, 5)
        .unwrap();
    assert_eq!(bind(&decimal, &values, 0).unwrap(), Value::from("-0.00017"));
    assert_eq!(
        bind(&decimal, &values, 1).unwrap(),
        Value::from("12345678901234567890.12345")
    );
    let text = "98765432109876543210987654321098.12345678";
    let n = text.parse::<Number>().unwrap();
    let encoded = LargeBinaryArray::from(vec![n.as_bytes()]);
    assert_eq!(
        bind(&existing("decimal", "decimal(40,8)"), &encoded, 0).unwrap(),
        Value::from(text)
    );
}

#[test]
fn binary_data_and_json_have_different_parameter_encodings() {
    let bytes = [0, 255, 0];
    let raw = BinaryViewArray::from(vec![bytes.as_slice()]);
    assert_eq!(
        bind(&Column::new(ValueKind::Binary), &raw, 0).unwrap(),
        Value::Bytes(bytes.to_vec())
    );
    let text = r#"{"qty":7}"#;
    let json = json_value::parse(text, &mut RowWork::new(None)).unwrap();
    let data = LargeBinaryArray::from(vec![json.as_slice()]);
    let target = Column::new(ValueKind::Nominal(ValueLogicalType::Json));
    assert_eq!(bind(&target, &data, 0).unwrap(), Value::from(text));
}

#[test]
fn midnight_rollover_and_instant_offset_apply_only_to_temporal_types() {
    let precision = TemporalPrecision::new(12).unwrap();
    let clock = Column::new(ValueKind::Temporal(TemporalType::Time(precision)));
    let last = novarocks_scalar_types::PICOS_PER_DAY - 500_000;
    let times = Int64Array::from(vec![last - 1, last]);
    assert_eq!(
        bind(&clock, &times, 0).unwrap(),
        Value::Time(false, 0, 23, 59, 59, 999999)
    );
    assert_eq!(
        bind(&clock, &times, 1).unwrap(),
        Value::Time(false, 0, 0, 0, 0, 0)
    );
    assert_eq!(
        bind(&existing("bigint", "bigint"), &times, 1).unwrap(),
        Value::Int(last)
    );
    let instant = TemporalMicros::new(-1, 500_000).unwrap();
    let wall = TemporalType::Timestamp(precision);
    let TemporalCarrier::Wide(bytes) = TemporalValue::Timestamp(instant).to_carrier(wall).unwrap()
    else {
        panic!("wide timestamp")
    };
    let array = FixedSizeBinaryArray::try_from(vec![&bytes]).unwrap();
    assert_eq!(
        bind(&Column::new(ValueKind::Temporal(wall)), &array, 0).unwrap(),
        Value::Date(1970, 1, 1, 0, 0, 0, 0)
    );
    let zoned = TemporalType::TimestampWithTimeZone(precision);
    let value = TemporalValue::TimestampWithTimeZone {
        instant,
        zone: TimeZoneKey::UTC,
    };
    let TemporalCarrier::ZonedTimestamp(bytes) = value.to_carrier(zoned).unwrap() else {
        panic!("zoned timestamp")
    };
    let array = FixedSizeBinaryArray::try_from(vec![&bytes]).unwrap();
    assert_eq!(
        bind(&Column::new(ValueKind::Temporal(zoned)), &array, 0).unwrap(),
        Value::Date(1970, 1, 1, 8, 0, 0, 0)
    );
    let dates = Date32Array::from(vec![-1]);
    assert_eq!(
        bind(&existing("date", "date"), &dates, 0).unwrap(),
        Value::Date(1969, 12, 31, 0, 0, 0, 0)
    );
}
