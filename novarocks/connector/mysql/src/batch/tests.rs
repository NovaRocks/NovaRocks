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
    let command = Command {
        sql: String::new(),
        inputs: vec![0, 1],
        sink_id: Some(-73),
        visibility: Visibility::Private,
    };
    let row = |i| {
        command
            .parameters(
                &columns,
                &batch,
                i,
                SessionOffset(0),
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

#[test]
fn assignments_use_old_key_bytes_only_for_matched_actions() {
    let old = &[0xff, 0, 0x7f][..];
    let batch = RecordBatch::try_from_iter([
        ("new", Arc::new(Int32Array::from(vec![9, 10])) as ArrayRef),
        (
            "old",
            Arc::new(BinaryViewArray::from(vec![Some(old), None])) as ArrayRef,
        ),
    ])
    .unwrap();
    let columns = [existing("int", "int"), Column::old_key()];
    let mut command = Command {
        sql: String::new(),
        inputs: vec![0, 1],
        sink_id: None,
        visibility: Visibility::Transactional,
    };
    let row = |cmd: &Command, i| {
        cmd.parameters(
            &columns,
            &batch,
            i,
            SessionOffset(0),
            &mut RowWork::new(None),
        )
    };
    assert_eq!(
        row(&command, 0).unwrap(),
        [Value::Int(9), Value::Bytes(old.to_vec())]
    );
    assert!(row(&command, 1).is_err());
    command.inputs = vec![0];
    assert_eq!(row(&command, 1).unwrap(), [Value::Int(10)]);
}

#[test]
fn action_numbers_are_one_based_and_must_be_present() {
    let actions = Int64Array::from(vec![Some(1), Some(2), Some(0), Some(-1), None]);
    assert_eq!(action_index(None, 0).unwrap(), 0);
    assert_eq!(action_index(Some(&actions), 0).unwrap(), 0);
    assert_eq!(action_index(Some(&actions), 1).unwrap(), 1);
    for row in 2..5 {
        assert!(action_index(Some(&actions), row).is_err());
    }
}

#[test]
fn transactional_effects_wait_for_commit_and_survive_lost_replies() {
    let effects = ConnectorWriteEffects::default();
    let mut txn = Transaction::default();
    let send = |t: &mut Transaction| {
        t.sending(Visibility::Transactional, Some(&effects))
            .unwrap()
    };
    for affected in [1, 0] {
        let token = send(&mut txn);
        txn.executed(token, affected);
    }
    assert_eq!(effects.snapshot(), (0, 2));
    txn.committed();
    assert_eq!(effects.snapshot(), (1, 0));
    let token = send(&mut txn);
    txn.executed(token, 1);
    assert!(send(&mut txn).is_none());
    txn.rolled_back();
    assert_eq!(effects.snapshot(), (1, 0));
    {
        let mut lost = txn;
        let token = send(&mut lost);
        lost.executed(token, 1);
    }
    assert_eq!(effects.snapshot(), (1, 1));
}

#[test]
fn immediate_effects_survive_rollback_and_private_writes_are_invisible() {
    let effects = ConnectorWriteEffects::default();
    let mut txn = Transaction::default();
    assert!(txn.sending(Visibility::Immediate, None).is_err());
    let token = txn.sending(Visibility::Private, None).unwrap();
    txn.executed(token, 10);
    txn.committed();
    assert_eq!(effects.snapshot(), (0, 0));
    let first = txn.sending(Visibility::Immediate, Some(&effects)).unwrap();
    txn.executed(first, 1);
    assert_eq!(effects.snapshot(), (1, 0));
    {
        let _lost = txn.sending(Visibility::Immediate, Some(&effects)).unwrap();
    }
    txn.rolled_back();
    assert_eq!(effects.snapshot(), (1, 1));
}
