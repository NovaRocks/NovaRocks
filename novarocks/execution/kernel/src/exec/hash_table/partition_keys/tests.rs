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

//! Adjacent rows represent equal SQL keys. Check the complete tuple hash
//! before the destination modulus can hide a difference. The stream sink
//! consumes these same columns through its actual routing paths.

use super::{tests::hashes, *};
use crate::exec::expr::test_support::HarnessControl;
use arrow::{
    array::{BinaryArray, DictionaryArray, LargeBinaryArray, NullArray, StringArray, StructArray},
    buffer::{NullBuffer, OffsetBuffer},
    datatypes::{Field, Int32Type, i256},
};
use novarocks_functions::{EvaluatedArgument, PreparedCastRecipe, Selection};
use novarocks_scalar_types::{
    CharacterKind, CharacterType, IntervalField, IntervalQualifier, Number, NumberError,
    PartitionHashDomain, TemporalCarrier, TemporalMicros, TemporalPrecision, TemporalType,
    TemporalValue, TimeZoneKey, TrinoCastMode, ValueField, ValueKind, ValueLayout, ValueTypeRef,
};
use std::sync::Arc;

type Column = (ArrayRef, FunctionValueType);

fn binding(kind: ValueKind, carrier: &DataType) -> FunctionValueType {
    let storage = ValueTypeStorageLifetime::pure();
    FunctionValueType::try_from_value(
        ValueTypeRef::try_new(kind, true, storage.clone()).unwrap(),
        ValueLayout::try_new(carrier, storage).unwrap(),
    )
    .unwrap()
}

fn physical(values: impl Array + 'static) -> Column {
    let ty = FunctionValueType::new(values.data_type().clone(), true);
    (Arc::new(values), ty)
}

fn fixed<const N: usize>(left: [u8; N], right: [u8; N]) -> ArrayRef {
    Arc::new(
        FixedSizeBinaryArray::try_from_sparse_iter_with_size(
            [Some(left), Some(right), None, None].into_iter(),
            N as i32,
        )
        .unwrap(),
    )
}

fn temporal(ty: TemporalType, left: TemporalValue, right: TemporalValue) -> Column {
    use TemporalCarrier::*;
    let array: ArrayRef = match (left.to_carrier(ty).unwrap(), right.to_carrier(ty).unwrap()) {
        (I32(x), I32(y)) => Arc::new(Int32Array::from(vec![Some(x), Some(y), None, None])),
        (I64(x), I64(y)) => Arc::new(Int64Array::from(vec![Some(x), Some(y), None, None])),
        (TimestampMicros(x), TimestampMicros(y)) => {
            Arc::new(TimestampMicrosecondArray::from(vec![
                Some(x),
                Some(y),
                None,
                None,
            ]))
        }
        (ZonedTime(x), ZonedTime(y)) => fixed(x, y),
        (ZonedTimestamp(x), ZonedTimestamp(y)) => fixed(x, y),
        (Wide(x), Wide(y)) => fixed(x, y),
        _ => panic!("unexpected temporal pair"),
    };
    (array, binding(ValueKind::Temporal(ty), &ty.carrier()))
}

fn temporal_pairs() -> Vec<Column> {
    use IntervalField::{Day, Month, Second, Year};
    use TemporalPrecision as P;
    use TemporalType as T;
    use TemporalValue as V;
    let interval = |start, end, precision| {
        T::Interval(IntervalQualifier::new(start, end, 2, precision).unwrap())
    };
    let instant = TemporalMicros::from_picos(-1).unwrap();
    let time = V::Time(123);
    let timestamp = V::Timestamp(instant);
    let micros = TemporalMicros::new(-1, 0).unwrap();
    let months = V::IntervalYearMonth(-13);
    vec![
        temporal(T::Time(P::PICOSECONDS), time, time),
        temporal(
            T::Timestamp(P::MICROSECONDS),
            V::Timestamp(micros),
            V::Timestamp(micros),
        ),
        temporal(T::Timestamp(P::PICOSECONDS), timestamp, timestamp),
        // 01:00 +01:00 and 00:00 UTC, with the same final picosecond.
        temporal(
            T::TimeWithTimeZone(P::PICOSECONDS),
            V::TimeWithTimeZone {
                picos: 3_600_000_000_000_001,
                offset_minutes: 60,
            },
            V::TimeWithTimeZone {
                picos: 1,
                offset_minutes: 0,
            },
        ),
        temporal(
            T::TimestampWithTimeZone(P::PICOSECONDS),
            V::TimestampWithTimeZone {
                instant,
                zone: TimeZoneKey::parse("Asia/Shanghai").unwrap(),
            },
            V::TimestampWithTimeZone {
                instant,
                zone: TimeZoneKey::UTC,
            },
        ),
        temporal(interval(Year, Month, P::WHOLE_SECONDS), months, months),
        temporal(
            interval(Day, Second, P::MICROSECONDS),
            V::IntervalDayTime(micros),
            V::IntervalDayTime(micros),
        ),
        temporal(
            interval(Day, Second, P::PICOSECONDS),
            V::IntervalDayTime(instant),
            V::IntervalDayTime(instant),
        ),
    ]
}

fn char_pair() -> Column {
    let ty = binding(
        ValueKind::BoundedCharacter(CharacterType::new(CharacterKind::Char, 2).unwrap()),
        &DataType::Utf8,
    );
    let cast = PreparedCastRecipe::try_new_trino(
        &FunctionValueType::new(DataType::Utf8, true),
        &ty,
        TrinoCastMode::Explicit,
        &HarnessControl,
    )
    .unwrap();
    let source: ArrayRef = Arc::new(StringArray::from(vec!["a", "a x", "中 ", "中"]));
    let values = cast
        .evaluate_selected(
            EvaluatedArgument::Column(&source),
            Selection::all(4),
            &[],
            &HarnessControl,
        )
        .unwrap();
    assert!(values.errors().is_empty());
    (values.values().clone(), ty)
}

fn number_pair() -> Column {
    let values = ["1.0", "1.00", "NaN", "NaN"]
        .map(|text| Number::parse_observed::<NumberError>(text, || Ok(())).unwrap());
    let array = LargeBinaryArray::from(values.iter().map(|n| n.as_bytes()).collect::<Vec<_>>());
    (
        Arc::new(array),
        FunctionValueType::try_with_logical_type(
            DataType::LargeBinary,
            true,
            ValueLogicalType::Number,
        )
        .unwrap(),
    )
}

fn nested(array: &ArrayRef, ty: &FunctionValueType) -> [Column; 2] {
    let field = Arc::new(Field::new("v", array.data_type().clone(), true));
    let list = ListArray::new(
        field.clone(),
        OffsetBuffer::new(vec![0_i32, 1, 2, 3, 4].into()),
        array.clone(),
        None,
    );
    let list_ty = binding(ValueKind::List(ty.value_type().clone()), list.data_type());
    let row = StructArray::new(vec![field].into(), vec![array.clone()], None);
    let member = ValueField::new(
        "v",
        ty.value_type().clone(),
        ValueTypeStorageLifetime::pure(),
    );
    let row_ty = binding(ValueKind::Struct(vec![member].into()), row.data_type());
    [(Arc::new(list), list_ty), (Arc::new(row), row_ty)]
}

pub(crate) fn equal_pairs() -> Vec<Column> {
    let mut columns = vec![
        physical(BooleanArray::from(vec![true, true, false, false])),
        physical(Int8Array::from(vec![-1, -1, 0, 0])),
        physical(Int16Array::from(vec![-1, -1, 0, 0])),
        physical(Int32Array::from(vec![-1, -1, 0, 0])),
        physical(Int64Array::from(vec![-1, -1, 0, 0])),
        physical(Date32Array::from(vec![-1, -1, 0, 0])),
        physical(
            Decimal128Array::from(vec![-10, -10, 0, 0])
                .with_precision_and_scale(38, 2)
                .unwrap(),
        ),
        physical(
            Decimal256Array::from(vec![i256::ONE, i256::ONE, i256::ZERO, i256::ZERO])
                .with_precision_and_scale(76, 3)
                .unwrap(),
        ),
        physical(StringArray::from(vec!["é", "é", "", ""])),
        physical(BinaryArray::from(vec![&b"\0x"[..], b"\0x", b"", b""])),
    ];
    for logical in [ValueLogicalType::LargeInt, ValueLogicalType::Uuid] {
        let ty =
            FunctionValueType::try_with_logical_type(DataType::FixedSizeBinary(16), true, logical)
                .unwrap();
        columns.push((fixed([0x81; 16], [0x81; 16]), ty));
    }
    let mut leaves = vec![
        physical(Float32Array::from(vec![
            0.0,
            -0.0,
            f32::NAN,
            f32::from_bits(0xffc0_0081),
        ])),
        physical(Float64Array::from(vec![
            0.0,
            -0.0,
            f64::NAN,
            f64::from_bits(0xfff8_0000_0000_0081),
        ])),
        number_pair(),
        char_pair(),
    ];
    leaves.extend(temporal_pairs());
    for (array, ty) in leaves {
        columns.extend(nested(&array, &ty));
        columns.push((array, ty));
    }
    let (nulls, unknown) = physical(NullArray::new(4));
    columns.extend(nested(&nulls, &unknown));
    // The payload behind a NULL parent must not affect the key.
    let parent = StructArray::new(
        vec![Arc::new(Field::new("n", DataType::Int64, true))].into(),
        vec![Arc::new(Int64Array::from(vec![
            Some(5),
            Some(-7),
            None,
            None,
        ]))],
        Some(NullBuffer::from(vec![false, false, true, true])),
    );
    columns.push(physical(parent));
    let dictionary = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![Some(1), Some(0), None, None]),
        Arc::new(StringArray::from(vec!["a", "a"])),
    )
    .unwrap();
    columns.push((
        Arc::new(dictionary),
        FunctionValueType::new(DataType::Utf8, true),
    ));
    columns
}

#[test]
fn equal_keys_share_the_complete_v1_hash_at_both_partition_levels() {
    for (array, ty) in equal_pairs() {
        for algorithm in [
            PartitionHashAlgorithm::ExchangeV1,
            PartitionHashAlgorithm::HierarchicalV1,
        ] {
            assert!(algorithm.supports_partition_value_type(&ty), "{ty:?}");
        }
        let actual = hashes(array, ty.clone(), &[0, 1, 2, 3]);
        let (pairs, remainder) = actual.as_chunks::<2>();
        assert!(remainder.is_empty());
        for [left, right] in pairs {
            let (a, b) = (left.unwrap(), right.unwrap());
            assert_eq!(a, b, "{ty:?}");
            for domain in [
                PartitionHashDomain::InstanceV1,
                PartitionHashDomain::DriverV1,
            ] {
                assert_eq!(domain.mix(a), domain.mix(b), "{ty:?}");
            }
        }
    }
}

#[test]
fn unknown_and_large_utf8_keep_their_top_level_and_member_eligibility() {
    let unknown = FunctionValueType::new(DataType::Null, true);
    let large = FunctionValueType::new(DataType::LargeUtf8, true);
    let nested = FunctionValueType::new(
        DataType::List(Arc::new(Field::new("item", DataType::LargeUtf8, true))),
        true,
    );
    for algorithm in [
        PartitionHashAlgorithm::ExchangeV1,
        PartitionHashAlgorithm::HierarchicalV1,
    ] {
        assert!(!algorithm.supports_partition_value_type(&unknown));
        assert!(algorithm.supports_partition_value_type(&large));
        assert!(!algorithm.supports_partition_value_type(&nested));
    }
}
