// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Decimal128Array, Decimal256Array, DictionaryArray, FixedSizeBinaryArray,
    Float32Array, Float64Array, Int32Array, Int64Array, LargeBinaryArray, ListArray, StringArray,
    StringViewArray, StructArray, types::Int32Type,
};
use arrow_buffer::{NullBuffer, i256};
use arrow_schema::{DataType, Field};
use novarocks_scalar_types::{
    CharacterKind, CharacterType, FunctionValueType, Number, TemporalCarrier, TemporalMicros,
    TemporalPrecision, TemporalType, TemporalValue, TimeZoneKey, ValueKind, ValueLayout,
    ValueLogicalType, ValueTypeRef, ValueTypeStorageLifetime, is_orderable_observed,
};
use novarocks_value_arrays::{
    ValueFailure,
    control::uncontrolled,
    hash_eq::KeyRows,
    ordered::{Order, OrderedArray, PreparedOrder},
};

fn typed(kind: ValueKind, layout: &DataType) -> FunctionValueType {
    let storage = ValueTypeStorageLifetime::pure();
    FunctionValueType::try_from_value(
        ValueTypeRef::try_new(kind, true, storage.clone()).unwrap(),
        ValueLayout::try_new(layout, storage).unwrap(),
    )
    .unwrap()
}

fn key(values: &OrderedArray<'_>, row: usize, order: Order) -> Vec<u8> {
    let mut key = vec![];
    values
        .write_key(row, order, &mut uncontrolled, &mut |bytes| {
            key.extend_from_slice(bytes);
            Ok(())
        })
        .unwrap();
    key
}

// Each right-hand key is prepared from an independent slice. Expected ranks
// are supplied by the fixture and never computed from either ordering path.
fn check(ty: FunctionValueType, values: ArrayRef, ranks: &[i32], first: &[i32]) {
    let ops = PreparedOrder::new(&ty, &mut uncontrolled).unwrap();
    let left = ops.bind(&values, KeyRows::All, &mut uncontrolled).unwrap();
    for nulls_first in [false, true] {
        let rank = if nulls_first { first } else { ranks };
        assert_eq!(rank.len(), values.len());
        for descending in [false, true] {
            let order = Order {
                descending,
                nulls_first,
            };
            for i in 0..values.len() {
                let a = key(&left, i, order);
                for j in 0..values.len() {
                    let slice = values.slice(j, 1);
                    let other = PreparedOrder::new(&ty, &mut uncontrolled).unwrap();
                    let right = other.bind(&slice, KeyRows::All, &mut uncontrolled).unwrap();
                    let b = key(&right, 0, order);
                    let mut expected = rank[i].cmp(&rank[j]);
                    if descending && !values.is_null(i) && !values.is_null(j) {
                        expected = expected.reverse();
                    }
                    assert_eq!(
                        left.compare(i, &right, 0, order, &mut uncontrolled)
                            .unwrap(),
                        expected,
                        "{order:?} {i} {j}"
                    );
                    assert_eq!(a.cmp(&b), expected, "{order:?} {i} {j}");
                    if i != j && !expected.is_eq() {
                        assert!(!b.starts_with(&a));
                    }
                }
            }
        }
    }
}

fn physical(values: ArrayRef, ranks: &[i32], first: &[i32]) {
    check(
        FunctionValueType::new(values.data_type().clone(), true),
        values,
        ranks,
        first,
    );
}

#[test]
fn floating_order_keeps_nulls_independent_of_direction() {
    macro_rules! cases {
        ($array:ty, $f:ty, $nan:expr) => {{
            let values = <$array>::from(vec![
                None,
                Some(<$f>::NEG_INFINITY),
                Some(-1.0),
                Some(-0.0),
                Some(0.0),
                Some(1.0),
                Some(<$f>::INFINITY),
                Some(<$f>::NAN),
                Some(<$f>::from_bits($nan)),
            ]);
            physical(
                Arc::new(values),
                &[6, 0, 1, 2, 2, 3, 4, 5, 5],
                &[0, 2, 3, 4, 4, 5, 6, 1, 1],
            );
        }};
    }
    cases!(Float32Array, f32, 0xff80_0001);
    cases!(Float64Array, f64, 0xfff0_0000_0000_0001);
}

#[test]
fn signed_domains_are_selected_from_the_declaration() {
    let ranks = &[0, 1, 2, 3];
    physical(
        Arc::new(Int64Array::from(vec![i64::MIN, -1, 0, i64::MAX])),
        ranks,
        ranks,
    );
    physical(
        Arc::new(Decimal128Array::from(vec![-121, -120, 0, 3])),
        ranks,
        ranks,
    );
    physical(
        Arc::new(Decimal256Array::from(vec![
            i256::MIN,
            i256::from_i128(-1),
            i256::ZERO,
            i256::MAX,
        ])),
        ranks,
        ranks,
    );
    let bytes: ArrayRef = Arc::new(
        FixedSizeBinaryArray::try_from_iter(
            [i128::MIN, -1, 0, i128::MAX]
                .into_iter()
                .map(i128::to_be_bytes),
        )
        .unwrap(),
    );
    for (domain, ranks) in [
        (ValueLogicalType::LargeInt, [0, 1, 2, 3]),
        (ValueLogicalType::Uuid, [2, 3, 0, 1]),
        (ValueLogicalType::IpAddress, [2, 3, 0, 1]),
    ] {
        check(
            FunctionValueType::try_with_logical_type(bytes.data_type().clone(), true, domain)
                .unwrap(),
            bytes.clone(),
            &ranks,
            &ranks,
        );
    }
}

#[test]
fn number_uses_its_own_nan_position_and_numeric_equality() {
    let numbers = ["-Infinity", "-1", "0", "1.00", "1", "Infinity", "NaN"]
        .map(|s| s.parse::<Number>().unwrap());
    let array = LargeBinaryArray::from_iter_values(numbers.iter().map(Number::as_bytes));
    let ty = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Number,
    )
    .unwrap();
    let ranks = &[0, 1, 2, 3, 3, 4, 5];
    check(ty, Arc::new(array), ranks, ranks);
}

#[test]
fn timestamps_keep_full_precision_but_discard_zone_for_ordering() {
    let ty = TemporalType::TimestampWithTimeZone(TemporalPrecision::PICOSECONDS);
    let bytes = [(7, 0), (7, 600), (8, 0)].map(|(fraction, offset)| {
        let time = TemporalValue::TimestampWithTimeZone {
            instant: TemporalMicros::new(-1, fraction).unwrap(),
            zone: TimeZoneKey::from_offset_minutes(offset).unwrap(),
        };
        let TemporalCarrier::ZonedTimestamp(bytes) = time.to_carrier(ty).unwrap() else {
            panic!()
        };
        bytes
    });
    let array = FixedSizeBinaryArray::try_from_iter(bytes.into_iter()).unwrap();
    check(
        typed(ValueKind::Temporal(ty), &ty.carrier()),
        Arc::new(array),
        &[0, 0, 1],
        &[0, 0, 1],
    );
}

fn char_type(width: u32) -> FunctionValueType {
    typed(
        ValueKind::BoundedCharacter(CharacterType::new(CharacterKind::Char, width).unwrap()),
        &DataType::Utf8,
    )
}

#[test]
fn char_virtual_padding_only_visits_stored_bytes() {
    let array: ArrayRef = Arc::new(StringArray::from(vec![
        "", "   ", " a", "a\x01", "a \x01", "a", "a ", "a b", "ab", "é",
    ]));
    let ranks = &[0, 0, 1, 2, 3, 4, 4, 5, 6, 7];
    check(char_type(3), array.clone(), ranks, ranks);
    let keys = |width| {
        let ops = PreparedOrder::new(&char_type(width), &mut uncontrolled).unwrap();
        let bound = ops.bind(&array, KeyRows::All, &mut uncontrolled).unwrap();
        key(
            &bound,
            5,
            Order {
                descending: true,
                nulls_first: false,
            },
        )
    };
    assert_eq!(keys(3).len(), keys(65536).len());
    let spaces = Arc::new(StringArray::from(vec![
        "a  \x01", "a \x01", "a", "a  x", "a x",
    ]));
    check(char_type(4), spaces, &[1, 0, 2, 3, 4], &[1, 0, 2, 3, 4]);
}

#[test]
fn dictionary_ids_are_local_and_variable_bytes_are_delimited() {
    let vals = vec![Some(""), Some("\0"), Some("\0b"), Some("a"), None];
    let text: ArrayRef = Arc::new(StringViewArray::from(vals.clone()));
    physical(text.clone(), &[0, 1, 2, 3, 4], &[1, 2, 3, 4, 0]);
    let dict: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![4, 3, 2, 1, 0]),
            Arc::new(StringArray::from(
                vals.into_iter().rev().collect::<Vec<_>>(),
            )),
        )
        .unwrap(),
    );
    let ops = PreparedOrder::new(
        &FunctionValueType::new(DataType::Utf8, true),
        &mut uncontrolled,
    )
    .unwrap();
    let view = PreparedOrder::new(
        &FunctionValueType::new(DataType::Utf8View, true),
        &mut uncontrolled,
    )
    .unwrap();
    let left = ops.bind(&dict, KeyRows::All, &mut uncontrolled).unwrap();
    let right = view.bind(&text, KeyRows::All, &mut uncontrolled).unwrap();
    for i in 0..text.len() {
        let order = Order {
            descending: true,
            nulls_first: true,
        };
        assert_eq!(key(&left, i, order), key(&right, i, order));
        assert!(
            left.compare(i, &right, i, order, &mut uncontrolled)
                .unwrap()
                .is_eq()
        );
    }
}

#[test]
fn nested_nulls_follow_the_body_and_mask_unreachable_rows() {
    let list = ListArray::from_iter_primitive::<Int32Type, _, _>([
        Some(vec![]),
        Some(vec![Some(0)]),
        Some(vec![Some(0), None]),
        Some(vec![None]),
        None,
    ]);
    physical(Arc::new(list), &[0, 1, 2, 3, 4], &[1, 3, 4, 2, 0]);
    let row = StructArray::new(
        vec![Arc::new(Field::new("k", DataType::Int32, true))].into(),
        vec![Arc::new(Int32Array::from(vec![
            Some(1),
            None,
            Some(7),
            Some(9),
        ]))],
        Some(NullBuffer::from(vec![true, true, false, false])),
    );
    physical(Arc::new(row), &[0, 1, 2, 2], &[2, 1, 0, 0]);
}

#[test]
fn long_keys_preserve_the_original_stop() {
    let text: ArrayRef = Arc::new(StringArray::from(vec!["x".repeat(256 * 1024)]));
    let ops = PreparedOrder::new(
        &FunctionValueType::new(DataType::Utf8, true),
        &mut uncontrolled,
    )
    .unwrap();
    let values = ops.bind(&text, KeyRows::All, &mut uncontrolled).unwrap();
    let mut seen = 0;
    let mut out = vec![];
    let result = values.write_key(
        0,
        Order {
            descending: false,
            nulls_first: false,
        },
        &mut |count| {
            seen += count;
            if seen > 100_000 {
                Err("cancelled")
            } else {
                Ok(())
            }
        },
        &mut |part| {
            out.extend_from_slice(part);
            Ok(())
        },
    );
    assert!(matches!(result, Err(ValueFailure::Caller("cancelled"))));
    assert!(out.len() < 256 * 1024);
    let json = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Json,
    )
    .unwrap();
    assert!(!is_orderable_observed(json.value_type(), &mut uncontrolled).unwrap());
}
