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

//! Check the internal scalar wire mapping and timezone presence.

use super::*;
use arrow::datatypes::{Field, UnionFields, UnionMode};
use std::sync::Arc;

type DecimalConstructor = fn(u8, i8) -> DataType;
type WireDecimalConstructor = fn(plan::ArrowDecimalType) -> Kind;

#[test]
fn all_twenty_one_primitive_variants_have_independent_stable_wire_numbers() {
    let expected = [
        (DataType::Null, 1),
        (DataType::Boolean, 2),
        (DataType::Int8, 3),
        (DataType::Int16, 4),
        (DataType::Int32, 5),
        (DataType::Int64, 6),
        (DataType::UInt8, 7),
        (DataType::UInt16, 8),
        (DataType::UInt32, 9),
        (DataType::UInt64, 10),
        (DataType::Float16, 11),
        (DataType::Float32, 12),
        (DataType::Float64, 13),
        (DataType::Date32, 14),
        (DataType::Date64, 15),
        (DataType::Binary, 16),
        (DataType::BinaryView, 17),
        (DataType::LargeBinary, 18),
        (DataType::Utf8, 19),
        (DataType::Utf8View, 20),
        (DataType::LargeUtf8, 21),
    ];
    for (data_type, number) in expected {
        assert_eq!(
            encode_scalar(&data_type).unwrap(),
            Some(Kind::Primitive(number))
        );
        assert_eq!(
            decode_scalar(&Kind::Primitive(number)).unwrap(),
            Some(data_type)
        );
    }
}

#[test]
fn temporal_units_preserve_timezone_absence_empty_and_exact_text() {
    for (unit, number) in [
        (TimeUnit::Second, 1),
        (TimeUnit::Millisecond, 2),
        (TimeUnit::Microsecond, 3),
        (TimeUnit::Nanosecond, 4),
    ] {
        for zone in [
            None,
            Some(""),
            Some("UTC"),
            Some("Asia/Shanghai"),
            Some("+05:30"),
        ] {
            let data_type = DataType::Timestamp(unit, zone.map(Into::into));
            let expected = Kind::Timestamp(plan::ArrowTimestampType {
                unit: number,
                timezone: zone.map(str::to_owned),
            });
            assert_eq!(encode_scalar(&data_type).unwrap(), Some(expected.clone()));
            assert_eq!(decode_scalar(&expected).unwrap(), Some(data_type));
        }
        let duration = Kind::Duration(plan::ArrowTimeType { unit: number });
        assert_eq!(
            encode_scalar(&DataType::Duration(unit)).unwrap(),
            Some(duration.clone())
        );
        assert_eq!(
            decode_scalar(&duration).unwrap(),
            Some(DataType::Duration(unit))
        );
        let time = if number <= 2 {
            Kind::Time32(plan::ArrowTimeType { unit: number })
        } else {
            Kind::Time64(plan::ArrowTimeType { unit: number })
        };
        let data_type = if number <= 2 {
            DataType::Time32(unit)
        } else {
            DataType::Time64(unit)
        };
        assert_eq!(encode_scalar(&data_type).unwrap(), Some(time.clone()));
        assert_eq!(decode_scalar(&time).unwrap(), Some(data_type));
    }
    for (unit, number) in [
        (IntervalUnit::YearMonth, 1),
        (IntervalUnit::DayTime, 2),
        (IntervalUnit::MonthDayNano, 3),
    ] {
        assert_eq!(
            encode_scalar(&DataType::Interval(unit)).unwrap(),
            Some(Kind::Interval(number))
        );
        assert_eq!(
            decode_scalar(&Kind::Interval(number)).unwrap(),
            Some(DataType::Interval(unit))
        );
    }
}

#[test]
fn all_decimal_widths_preserve_precision_and_every_negative_scale() {
    let constructors: [(DecimalConstructor, WireDecimalConstructor, u8); 4] = [
        (DataType::Decimal32, Kind::Decimal32, 9),
        (DataType::Decimal64, Kind::Decimal64, 18),
        (DataType::Decimal128, Kind::Decimal128, 38),
        (DataType::Decimal256, Kind::Decimal256, 76),
    ];
    for (data_type, wire_type, max_precision) in constructors {
        for scale in i8::MIN..=0 {
            let source = data_type(max_precision, scale);
            let expected = wire_type(plan::ArrowDecimalType {
                precision: u32::from(max_precision),
                scale: i32::from(scale),
            });
            assert_eq!(encode_scalar(&source).unwrap(), Some(expected.clone()));
            assert_eq!(decode_scalar(&expected).unwrap(), Some(source));
        }
        let source = data_type(max_precision, max_precision as i8);
        assert_eq!(
            decode_scalar(&encode_scalar(&source).unwrap().unwrap()).unwrap(),
            Some(source)
        );
    }
}

#[test]
fn fixed_binary_width_is_exact_and_never_authors_largeint_or_uuid() {
    for width in [0, 1, 16, i32::MAX] {
        assert_eq!(
            encode_scalar(&DataType::FixedSizeBinary(width)).unwrap(),
            Some(Kind::FixedSizeBinary(width))
        );
        assert_eq!(
            decode_scalar(&Kind::FixedSizeBinary(width)).unwrap(),
            Some(DataType::FixedSizeBinary(width))
        );
    }
    assert!(encode_scalar(&DataType::FixedSizeBinary(-1)).is_err());
    assert!(decode_scalar(&Kind::FixedSizeBinary(-1)).is_err());
}

#[test]
fn unspecified_and_unknown_closed_enums_are_errors_not_nearby_types() {
    for value in [0, -1, i32::MAX] {
        for kind in [
            Kind::Primitive(value),
            Kind::Timestamp(plan::ArrowTimestampType {
                unit: value,
                timezone: None,
            }),
            Kind::Time32(plan::ArrowTimeType { unit: value }),
            Kind::Time64(plan::ArrowTimeType { unit: value }),
            Kind::Duration(plan::ArrowTimeType { unit: value }),
            Kind::Interval(value),
        ] {
            assert!(matches!(decode_scalar(&kind), Err(E::InvalidShape(_))));
        }
    }
    for unit in [TimeUnit::Microsecond, TimeUnit::Nanosecond] {
        assert!(encode_scalar(&DataType::Time32(unit)).is_err());
        assert!(
            decode_scalar(&Kind::Time32(plan::ArrowTimeType {
                unit: encode_unit(&unit)
            }))
            .is_err()
        );
    }
    for unit in [TimeUnit::Second, TimeUnit::Millisecond] {
        assert!(encode_scalar(&DataType::Time64(unit)).is_err());
        assert!(
            decode_scalar(&Kind::Time64(plan::ArrowTimeType {
                unit: encode_unit(&unit)
            }))
            .is_err()
        );
    }
}

#[test]
fn decimal_representation_and_actual_parameter_grammar_reject_overflow_without_clamping() {
    let constructors: [(DecimalConstructor, WireDecimalConstructor, u8); 4] = [
        (DataType::Decimal32, Kind::Decimal32, 9),
        (DataType::Decimal64, Kind::Decimal64, 18),
        (DataType::Decimal128, Kind::Decimal128, 38),
        (DataType::Decimal256, Kind::Decimal256, 76),
    ];
    for (data_type, wire_type, max_precision) in constructors {
        for (precision, scale) in [
            (256, 0),
            (u32::MAX, 0),
            (1, 128),
            (1, -129),
            (1, i32::MIN),
            (1, i32::MAX),
            (0, 0),
            (u32::from(max_precision) + 1, 0),
            (1, 2),
        ] {
            assert!(matches!(
                decode_scalar(&wire_type(plan::ArrowDecimalType { precision, scale })),
                Err(E::InvalidShape(_))
            ));
        }
        for source in [
            data_type(0, 0),
            data_type(max_precision + 1, 0),
            data_type(1, 2),
        ] {
            assert!(encode_scalar(&source).is_err());
        }
    }
}

#[test]
fn timezone_spelling_round_trips_beyond_the_old_byte_limit() {
    for zone in [String::new(), "a".repeat(1024), "é".repeat(1024 / 2 + 1)] {
        let source = DataType::Timestamp(TimeUnit::Nanosecond, Some(zone.as_str().into()));
        let expected = Kind::Timestamp(plan::ArrowTimestampType {
            unit: 4,
            timezone: Some(zone),
        });
        assert_eq!(encode_scalar(&source).unwrap(), Some(expected.clone()));
        assert_eq!(decode_scalar(&expected).unwrap(), Some(source));
    }
}

#[test]
fn every_nested_variant_is_delegated_without_reconstructing_or_validating_its_references() {
    let field = Arc::new(Field::new("item", DataType::Int32, true));
    for data_type in [
        DataType::List(field.clone()),
        DataType::ListView(field.clone()),
        DataType::FixedSizeList(field.clone(), 1),
        DataType::LargeList(field.clone()),
        DataType::LargeListView(field.clone()),
        DataType::Struct(vec![field.clone()].into()),
        DataType::Union(UnionFields::empty(), UnionMode::Dense),
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
        DataType::Map(field.clone(), false),
        DataType::RunEndEncoded(field.clone(), field),
    ] {
        assert_eq!(encode_scalar(&data_type).unwrap(), None);
    }
    for kind in [
        Kind::ListFieldId(0),
        Kind::ListViewFieldId(u32::MAX),
        Kind::FixedSizeList(wire::FixedSizeList {
            item_field_id: Some(0),
            length: 1,
        }),
        Kind::LargeListFieldId(0),
        Kind::LargeListViewFieldId(u32::MAX),
        Kind::StructType(wire::StructFields {
            field_ids: vec![0, u32::MAX],
        }),
        Kind::UnionType(wire::UnionFields {
            mode: 2,
            fields: vec![],
        }),
        Kind::Dictionary(wire::DictionaryTypes {
            key_type_id: Some(0),
            value_type_id: Some(u32::MAX),
        }),
        Kind::Map(wire::MapField {
            entries_field_id: Some(0),
            ordered: true,
        }),
        Kind::RunEndEncoded(wire::RunEndEncodedFields {
            run_ends_field_id: Some(0),
            values_field_id: Some(u32::MAX),
        }),
    ] {
        assert_eq!(decode_scalar(&kind).unwrap(), None);
    }
}
