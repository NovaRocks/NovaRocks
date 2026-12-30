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
use crate::{
    Column, ColumnFlags,
    config::tests::{column, parse},
};
use arrow_array::{Array, BinaryViewArray, LargeBinaryArray, StringViewArray};

fn bind(kind: &str, declaration: &str) -> BoundColumn {
    let mut c = column(kind, declaration);
    c.characters = Some(6);
    c.collation = Some("utf8mb4_0900_ai_ci".into());
    c.nullable = true;
    c.bind(parse(&[]).unwrap().types, &Default::default(), true)
        .unwrap()
        .unwrap()
}
fn decode(c: &BoundColumn, v: Value) -> Result<ArrayRef, Error> {
    let row = mysql_common::row::new_row(
        vec![v],
        vec![Column::new(ColumnType::MYSQL_TYPE_STRING)].into(),
    );
    array(&[row], 0, c, SessionOffset(480), None)
}

#[test]
fn empty_query_still_checks_ordinals_and_sign() {
    let c = bind("bigint", "bigint unsigned");
    let check = |col| header::check(std::slice::from_ref(&c), &[col]);
    let raw = Column::new(ColumnType::MYSQL_TYPE_LONGLONG).with_name(b"c0");
    assert!(check(raw.clone()).is_err());
    let unsigned = raw.with_flags(ColumnFlags::UNSIGNED_FLAG);
    check(unsigned.clone()).unwrap();
    assert!(check(unsigned.with_name(b"c1")).is_err());
    assert!(header::check(&[], &[]).is_err());
    header::check(
        &[],
        &[Column::new(ColumnType::MYSQL_TYPE_LONG).with_name(b"c0")],
    )
    .unwrap();
}
#[test]
fn binary_and_character_values_preserve_empty_and_null() {
    for (kind, want) in [("char", "中"), ("varchar", "中 ")] {
        let c = bind(kind, kind);
        let a = decode(&c, Value::Bytes("中 ".as_bytes().to_vec())).unwrap();
        assert_eq!(
            a.as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap()
                .value(0),
            want
        );
        assert!(decode(&c, Value::Bytes(vec![255])).is_err());
        assert!(decode(&c, Value::NULL).unwrap().is_null(0));
    }
    let c = bind("varbinary", "varbinary(6)");
    for v in [vec![], vec![0, 255, 0]] {
        let a = decode(&c, Value::Bytes(v.clone())).unwrap();
        assert!(!a.is_null(0));
        assert_eq!(
            a.as_any()
                .downcast_ref::<BinaryViewArray>()
                .unwrap()
                .value(0),
            v
        );
    }
}
#[test]
fn exact_numbers_bits_and_json() {
    let a = decode(&bind("bigint", "bigint unsigned"), Value::UInt(u64::MAX)).unwrap();
    assert_eq!(
        a.as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap()
            .value(0),
        i128::from(u64::MAX)
    );
    assert!(decode(&bind("tinyint", "tinyint"), Value::Int(128)).is_err());
    let bit = bind("bit", "bit(1)");
    assert!(decode(&bit, Value::Bytes(vec![2])).is_err());
    assert!(
        decode(&bit, Value::Bytes(vec![1]))
            .unwrap()
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap()
            .value(0)
    );
    let raw = "98765432109876543210987654321098.12345678";
    let a = decode(&bind("decimal", "decimal(40,8)"), Value::from(raw)).unwrap();
    assert_eq!(
        a.as_any()
            .downcast_ref::<LargeBinaryArray>()
            .unwrap()
            .value(0),
        raw.parse::<Number>().unwrap().as_bytes()
    );
    let json = bind("json", "json");
    decode(&json, Value::from(r#"{"x":1}"#)).unwrap();
    assert!(decode(&json, Value::from("{")).is_err());
}

#[test]
fn calendar_and_clock_boundaries() {
    let time = bind("time", "time(6)");
    for (neg, days) in [(true, 0), (false, 1)] {
        assert!(decode(&time, Value::Time(neg, days, 1, 0, 0, 0)).is_err());
    }
    let a = decode(&time, Value::Time(false, 0, 23, 59, 59, 999999)).unwrap();
    assert_eq!(
        a.as_any().downcast_ref::<Int64Array>().unwrap().value(0),
        86_399_999_999_000_000
    );
    let date = bind("date", "date");
    assert!(
        decode(&date, Value::Date(0, 0, 0, 0, 0, 0, 0))
            .unwrap()
            .is_null(0)
    );
    assert_eq!(
        decode(&date, Value::Date(1970, 1, 1, 0, 0, 0, 0))
            .unwrap()
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap()
            .value(0),
        0
    );
    let local = Value::Date(2000, 1, 1, 0, 0, 0, 1);
    let t = decode(&bind("timestamp", "timestamp(6)"), local.clone()).unwrap();
    let d = decode(&bind("datetime", "datetime(6)"), local).unwrap();
    assert_eq!(
        d.as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap()
            .value(0),
        946684800000001
    );
    let instant = TemporalValue::TimestampWithTimeZone {
        instant: TemporalMicros::whole_micros(946656000000001),
        zone: TimeZoneKey::UTC,
    };
    let ValueKind::Temporal(ty) = bind("timestamp", "timestamp(6)").mapping.output else {
        panic!()
    };
    let TemporalCarrier::ZonedTimestamp(expected) = instant.to_carrier(ty).unwrap() else {
        panic!()
    };
    assert_eq!(
        t.as_any()
            .downcast_ref::<arrow_array::FixedSizeBinaryArray>()
            .unwrap()
            .value(0),
        expected
    );
}
