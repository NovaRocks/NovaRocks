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

use super::*;
use arrow_array::{DictionaryArray, ListArray, StringArray, StringViewArray, types::Int32Type};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{Field, Fields};
use novarocks_scalar_types::{
    CharacterType, ValueLayout, ValueLogicalType, ValueTypeStorageLifetime,
};
use std::{convert::Infallible, sync::Arc};

fn work(_: usize) -> Result<(), Infallible> {
    Ok(())
}

fn growth(_: std::alloc::Layout) -> Result<(), Infallible> {
    Ok(())
}

fn prepared(array: &ArrayRef, relation: KeyRelation) -> PreparedKeyOperations {
    PreparedKeyOperations::prepare_observed(
        &FunctionValueType::new(array.data_type().clone(), true),
        relation,
        &mut work,
    )
    .unwrap()
}

fn lists<const N: usize>(rows: Vec<[Option<i32>; N]>) -> ArrayRef {
    Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
        rows.into_iter().map(Some),
    ))
}

fn map_with_offsets(
    keys: ArrayRef,
    values: ArrayRef,
    lengths: impl IntoIterator<Item = usize>,
    nulls: Option<NullBuffer>,
) -> ArrayRef {
    let fields = Fields::from(vec![
        Field::new("key", keys.data_type().clone(), false),
        Field::new("value", values.data_type().clone(), true),
    ]);
    let entries = StructArray::new(fields, vec![keys, values], None);
    Arc::new(MapArray::new(
        Arc::new(Field::new("entries", entries.data_type().clone(), false)),
        OffsetBuffer::from_lengths(lengths),
        entries,
        nulls,
        false,
    ))
}

fn map(keys: ArrayRef, values: ArrayRef) -> ArrayRef {
    let len = keys.len();
    map_with_offsets(keys, values, [len], None)
}

fn compare(left: &ArrayRef, right: &ArrayRef, relation: KeyRelation) -> KeyComparison {
    let left_ops = prepared(left, relation);
    let right_ops = prepared(right, relation);
    let left = left_ops
        .bind_observed(left, KeyRows::All, &mut work)
        .unwrap();
    let right = right_ops
        .bind_observed(right, KeyRows::All, &mut work)
        .unwrap();
    left_ops
        .compare_observed(&left, 0, &right, 0, &mut growth, &mut work)
        .unwrap()
}

#[test]
fn lookup_prioritizes_a_sure_match_and_false_is_not_unknown() {
    let candidates = lists(vec![[None, Some(1)], [Some(2), Some(1)]]);
    let probes = lists(vec![[Some(2), Some(1)], [Some(2), Some(9)]]);
    let operations = prepared(&candidates, KeyRelation::Equal);
    let probes = operations
        .bind_observed(&probes, KeyRows::All, &mut work)
        .unwrap();
    let all = operations
        .bind_observed(&candidates, KeyRows::All, &mut work)
        .unwrap();
    let mut coverage = SelectionSet::try_new(2).unwrap();
    coverage.insert(0).unwrap();
    let only_uncertain = operations
        .bind_observed(&candidates, KeyRows::Selected(&coverage), &mut work)
        .unwrap();
    assert_eq!(
        operations
            .lookup_observed(&all, &probes, 0, &mut growth, &mut work)
            .unwrap(),
        KeyLookup::Found(1)
    );
    assert_eq!(
        operations
            .lookup_observed(&only_uncertain, &probes, 0, &mut growth, &mut work)
            .unwrap(),
        KeyLookup::Indeterminate
    );
    assert_eq!(
        operations
            .lookup_observed(&only_uncertain, &probes, 1, &mut growth, &mut work)
            .unwrap(),
        KeyLookup::Missing
    );
    assert_eq!(
        operations
            .compare_pairs_observed(
                &all,
                &probes,
                &[(0, 0), (0, 1), (1, 0), (0, 0)],
                &mut growth,
                &mut work
            )
            .unwrap(),
        vec![
            KeyComparison::Unknown,
            KeyComparison::False,
            KeyComparison::True,
            KeyComparison::Unknown
        ]
    );
    assert!(!operations.determinate_observed(&all, 0, &mut work).unwrap());
    assert!(matches!(
        operations.hash_observed(&only_uncertain, 1, &mut work),
        Err(ValueFailure::Value(ValueError::Invariant(
            ValueViolation::UndefinedRow
        )))
    ));
}

#[test]
fn map_equal_reduces_false_before_key_uncertainty_and_value_unknown() {
    let compare_with = |n| {
        let left_keys = [[None, Some(1)], [Some(2), Some(0)], [Some(3), Some(0)]];
        let right_keys = [[Some(8), Some(1)], [Some(2), Some(0)], [Some(3), Some(0)]];
        let left_values = [Some(5), None, Some(7)];
        let right_values = [Some(5), Some(1), Some(8)];
        let left = map(
            lists(left_keys[..n].to_vec()),
            Arc::new(Int32Array::from(left_values[..n].to_vec())),
        );
        let right = map(
            lists(right_keys[..n].to_vec()),
            Arc::new(Int32Array::from(right_values[..n].to_vec())),
        );
        let forward = compare(&left, &right, KeyRelation::Equal);
        assert_eq!(forward, compare(&right, &left, KeyRelation::Equal));
        (left, right, forward)
    };
    assert_eq!(compare_with(2).2, KeyComparison::Indeterminate);
    assert_eq!(compare_with(3).2, KeyComparison::False);

    let same_keys = lists(vec![[Some(2), Some(0)]]);
    let unknown_left = map(same_keys.clone(), Arc::new(Int32Array::from(vec![None])));
    let unknown_right = map(same_keys, Arc::new(Int32Array::from(vec![Some(1)])));
    assert_eq!(
        compare(&unknown_left, &unknown_right, KeyRelation::Equal),
        KeyComparison::Unknown
    );

    let (left, right, _) = compare_with(1);
    let enclosing_row = |value: ArrayRef, other: i32| -> ArrayRef {
        let fields = Fields::from(vec![
            Field::new("m", value.data_type().clone(), true),
            Field::new("other", DataType::Int32, true),
        ]);
        Arc::new(StructArray::new(
            fields,
            vec![value, Arc::new(Int32Array::from(vec![other]))],
            None,
        ))
    };
    // The first field raises inner key uncertainty. A known mismatch in
    // another field still proves the outer row unequal.
    assert_eq!(
        compare(
            &enclosing_row(left.clone(), 1),
            &enclosing_row(right.clone(), 2),
            KeyRelation::Equal
        ),
        KeyComparison::False
    );
    assert_eq!(
        compare(
            &enclosing_row(left, 1),
            &enclosing_row(right, 1),
            KeyRelation::Equal
        ),
        KeyComparison::Indeterminate
    );
}

#[test]
fn map_equal_checks_that_a_key_is_determinately_missing_in_either_direction() {
    let values: ArrayRef = Arc::new(Int32Array::from(vec![1, 2]));
    let left = map(
        lists(vec![[None, Some(1)], [Some(3), None]]),
        values.clone(),
    );
    let right = map(lists(vec![[Some(3), Some(1)], [Some(4), Some(9)]]), values);
    // Both left keys have an UNKNOWN comparison with [3,1], while [4,9]
    // is false against BOTH left keys.
    assert_eq!(
        compare(&left, &right, KeyRelation::Equal),
        KeyComparison::False
    );
    assert_eq!(
        compare(&right, &left, KeyRelation::Equal),
        KeyComparison::False
    );
}

#[test]
fn recursive_map_identity_is_an_equivalence_and_hashes_paired_entries() {
    let row = |order: [usize; 3], nan_bits, zero, swap_values| {
        let keys = [f64::from_bits(nan_bits), 1.0, 2.0];
        let values = if swap_values {
            [Some(zero), None, Some(9.0)]
        } else {
            [None, Some(zero), Some(9.0)]
        };
        let inner = map(
            Arc::new(Float64Array::from(order.map(|index| keys[index]).to_vec())),
            Arc::new(Float64Array::from(
                order.map(|index| values[index]).to_vec(),
            )),
        );
        map(Arc::new(Int32Array::from(vec![1])), inner)
    };
    let maps = [
        row([0, 1, 2], 0x7ff8_0000_0000_0001, -0.0, false),
        row([2, 0, 1], 0x7ff8_0000_0000_0011, 0.0, false),
        row([1, 2, 0], 0xfff8_0000_0000_0007, -0.0, false),
    ];
    let distinct = row([0, 1, 2], 0x7ff8_0000_0000_0001, -0.0, true);
    let op = prepared(&maps[0], KeyRelation::Identical);
    let values = maps
        .each_ref()
        .map(|a| op.bind_observed(a, KeyRows::All, &mut work).unwrap());
    let expected = op.hash_observed(&values[0], 0, &mut work).unwrap();
    for left in &values {
        assert_eq!(op.hash_observed(left, 0, &mut work).unwrap(), expected);
        for right in &values {
            assert_eq!(
                op.compare_observed(left, 0, right, 0, &mut growth, &mut work)
                    .unwrap(),
                KeyComparison::True
            );
        }
    }
    assert_eq!(
        compare(&maps[0], &distinct, KeyRelation::Identical),
        KeyComparison::False
    );
    assert_eq!(
        compare(&maps[0], &maps[0], KeyRelation::Equal),
        KeyComparison::False
    );
}

#[test]
fn forced_candidate_collision_verifies_the_actual_typed_key() {
    let maps = map(
        Arc::new(Int32Array::from(vec![7, 8])),
        Arc::new(Int32Array::from(vec![41, 42])),
    );
    let probes: ArrayRef = Arc::new(Int32Array::from(vec![8]));
    let map_op = prepared(&maps, KeyRelation::Identical);
    let probe_op = prepared(&probes, KeyRelation::Identical);
    let maps = map_op
        .bind_observed(&maps, KeyRows::All, &mut work)
        .unwrap();
    let probes = probe_op
        .bind_observed(&probes, KeyRows::All, &mut work)
        .unwrap();
    let origin = maps.position(0).unwrap();
    let Value::Map(map) = origin.read(&mut work).unwrap() else {
        panic!("expected map")
    };
    let probe = probes.position(0).unwrap();
    let same_hash = hash(probe, None, &mut work).unwrap();
    let mut index = MatchIndex {
        probe: false,
        slots: [None; 4].into_iter().collect::<AllocatedVec<_>>(),
        determinate: true,
    };
    let first = index.slot(same_hash);
    let second = index.next(first);
    index.slots[first] = Some(Candidate {
        hash: same_hash,
        row: 0,
    });
    index.slots[second] = Some(Candidate {
        hash: same_hash,
        row: 1,
    });
    let mut compare = ComparisonWork {
        relation: KeyRelation::Identical,
        growth: &mut growth,
        work: &mut work,
        allocator: &Global,
        json: None,
        compare_variant: &mut unsupported_variant_comparison,
        hash: MapHash::Collection(&mut unsupported_variant_hash),
    };
    assert_eq!(
        compare.lookup(probe, &map, &index).unwrap(),
        KeyLookup::Found(1)
    );
    index.slots[second] = None;
    assert_eq!(
        compare.lookup(probe, &map, &index).unwrap(),
        KeyLookup::Missing
    );
}

#[test]
fn carrier_offsets_dictionary_nulls_and_hidden_children_use_only_reachable_values() {
    let dictionary: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(2), Some(1), Some(0)]),
            Arc::new(StringArray::from(vec![Some("unselected"), None, Some("a")])),
        )
        .unwrap(),
    );
    let view: ArrayRef = Arc::new(StringViewArray::from(vec![Some("a"), None]));
    let dictionary_ops = PreparedKeyOperations::prepare_observed(
        &FunctionValueType::new(DataType::Utf8, true),
        KeyRelation::Identical,
        &mut work,
    )
    .unwrap();
    let view_ops = prepared(&view, KeyRelation::Identical);
    let dictionary = dictionary_ops
        .bind_observed(&dictionary, KeyRows::Range(0..2), &mut work)
        .unwrap();
    let view = view_ops
        .bind_observed(&view, KeyRows::All, &mut work)
        .unwrap();
    for row in 0..2 {
        assert_eq!(
            dictionary_ops
                .compare_observed(&dictionary, row, &view, row, &mut growth, &mut work)
                .unwrap(),
            KeyComparison::True
        );
        assert_eq!(
            dictionary_ops
                .hash_observed(&dictionary, row, &mut work)
                .unwrap(),
            view_ops.hash_observed(&view, row, &mut work).unwrap(),
        );
    }

    let left = map_with_offsets(
        Arc::new(Int32Array::from(vec![11, 4])),
        Arc::new(Int32Array::from(vec![None, Some(9)])),
        [1, 1],
        Some(NullBuffer::from(vec![false, true])),
    );
    let right = map_with_offsets(
        Arc::new(Int32Array::from(vec![99, 4])),
        Arc::new(Int32Array::from(vec![Some(99), Some(9)])),
        [1, 1],
        Some(NullBuffer::from(vec![false, true])),
    );
    assert_eq!(
        compare(&left, &right, KeyRelation::Identical),
        KeyComparison::True
    );
    assert_eq!(
        compare(
            &left.slice(1, 1),
            &right.slice(1, 1),
            KeyRelation::Identical
        ),
        KeyComparison::True
    );
}

#[test]
fn json_leaf_comparison_and_hash_use_prepared_keys_in_the_actual_scope() {
    use std::collections::BTreeMap;

    #[derive(Default)]
    struct Keys {
        prepared: BTreeMap<(usize, usize), &'static [u8]>,
        misses: usize,
    }
    impl JsonKeyStorage<Infallible> for Keys {
        fn prepare(&mut self, value: JsonKeyInput<'_>) -> Result<(), Infallible> {
            if let std::collections::btree_map::Entry::Vacant(entry) =
                self.prepared.entry(value.location())
            {
                let key: &[u8] = match value.bytes() {
                    b"1" | b"1.00" => b"number-one",
                    b"2" => b"number-two",
                    _ => panic!("JSON key preparation visited an undemanded coordinate"),
                };
                entry.insert(key);
                self.misses += 1;
            }
            Ok(())
        }

        fn prepared(&self, value: JsonKeyInput<'_>) -> Option<&[u8]> {
            self.prepared.get(&value.location()).copied()
        }
    }

    // A collision at the VARIANT leaf must not make two ROWs identical.
    let storage = ValueTypeStorageLifetime::pure();
    let fields = [
        ("j", ValueLogicalType::Json),
        ("v", ValueLogicalType::Variant),
    ]
    .map(|(name, logical)| {
        novarocks_scalar_types::ValueField::new(
            name,
            ValueTypeRef::try_new(ValueKind::Nominal(logical), true, storage.clone()).unwrap(),
            storage.clone(),
        )
    });
    let a = [4, 0, 0, 0, 1, 0, 0, 0];
    let b = [4, 0, 0, 0, 1, 0, 0, 4];
    let mixed: ArrayRef = Arc::new(StructArray::new(
        vec![
            Field::new("j", DataType::LargeBinary, true),
            Field::new("v", DataType::LargeBinary, true),
        ]
        .into(),
        vec![
            Arc::new(LargeBinaryArray::from(vec![
                b"1".as_slice(),
                b"1.00",
                b"1",
                b"2",
            ])),
            Arc::new(LargeBinaryArray::from(vec![a.as_slice(), &a, &b, &a])),
        ],
        None,
    ));
    let ty = FunctionValueType::try_from_value(
        ValueTypeRef::try_new(ValueKind::Struct(Box::new(fields)), true, storage.clone()).unwrap(),
        ValueLayout::try_new(mixed.data_type(), storage).unwrap(),
    )
    .unwrap();
    let ops = PreparedKeyOperations::prepare_collection_key_observed(
        &ty,
        KeyRelation::Identical,
        &mut work,
    )
    .unwrap();
    let column = ops.bind_observed(&mixed, KeyRows::All, &mut work).unwrap();
    let mut keys = Keys::default();
    let mut hash = |_: VariantRef<'_>, _: &mut Work<'_, Infallible>| {
        Ok(KeyHash {
            hash: 11,
            matchable: true,
        })
    };
    let is_null = |v: VariantRef<'_>| {
        matches!(
            v.value().kind(),
            crate::variant::ValueKind::Primitive(crate::variant::Primitive::Null)
        )
    };
    let mut equal = |a: VariantRef<'_>, b: VariantRef<'_>, _: &mut Work<'_, Infallible>| {
        Ok(is_null(a) == is_null(b))
    };
    let hashes = [0, 1, 2, 3].map(|i| {
        ops.hash_collection_key(&column, i, Some(&mut keys), &mut work, &mut hash)
            .unwrap()
    });
    assert_eq!(hashes[0], hashes[1]);
    assert_eq!(hashes[0], hashes[2]);
    assert_ne!(hashes[0], hashes[3]);
    for i in 1..4 {
        let actual = ops
            .compare_collection_keys(
                &column,
                &column,
                (0, i),
                &Global,
                Some(&mut keys),
                &mut work,
                &mut equal,
                &mut hash,
            )
            .unwrap();
        assert_eq!(
            actual,
            if i == 1 {
                KeyComparison::True
            } else {
                KeyComparison::False
            }
        );
    }

    let list = |items: &[Option<&[u8]>]| -> ArrayRef {
        Arc::new(ListArray::new(
            Arc::new(Field::new("item", DataType::LargeBinary, true)),
            OffsetBuffer::from_lengths([1, 1, 2]),
            Arc::new(LargeBinaryArray::from(items.to_vec())),
            Some(NullBuffer::from(vec![false, true, true])),
        ))
    };
    let left = list(&[Some(b"hidden"), Some(b"1"), Some(b"1.00"), Some(b"2")]);
    let right = list(&[
        Some(b"hidden"),
        Some(b"1.00"),
        Some(b"2"),
        Some(b"short-circuited"),
    ]);
    let storage = ValueTypeStorageLifetime::pure();
    let item = ValueTypeRef::try_new(
        ValueKind::Nominal(ValueLogicalType::Json),
        true,
        storage.clone(),
    )
    .unwrap();
    let ty = FunctionValueType::try_from_value(
        ValueTypeRef::try_new(ValueKind::List(item), true, storage.clone()).unwrap(),
        ValueLayout::try_new(left.data_type(), storage).unwrap(),
    )
    .unwrap();
    let ops =
        PreparedKeyOperations::prepare_with_json_observed(&ty, KeyRelation::Identical, &mut work)
            .unwrap();
    let left = ops.bind_observed(&left, KeyRows::All, &mut work).unwrap();
    let right = ops.bind_observed(&right, KeyRows::All, &mut work).unwrap();
    let mut keys = Keys::default();
    assert!(
        ops.hash_prepared_json_observed(&left, 1, &keys, &mut work)
            .is_err()
    );
    for (row, expected) in [
        (0, KeyComparison::True),
        (1, KeyComparison::True),
        (2, KeyComparison::False),
    ] {
        for _ in 0..2 {
            assert_eq!(
                ops.compare_with_json_in_observed(
                    &left,
                    &right,
                    (row, row),
                    &Global,
                    &mut keys,
                    &mut work
                )
                .unwrap(),
                expected,
            );
        }
    }
    for array in [&left, &right] {
        ops.prepare_json_leaves_observed(array, 0, &mut keys, &mut work)
            .unwrap();
    }
    assert_eq!(keys.misses, 4);
    assert_eq!(
        ops.hash_prepared_json_observed(&left, 1, &keys, &mut work)
            .unwrap(),
        ops.hash_prepared_json_observed(&right, 1, &keys, &mut work)
            .unwrap()
    );
}

#[test]
fn char_and_nominal_domains_are_prepared_from_the_declaration() {
    let chars: ArrayRef = Arc::new(StringArray::from(vec!["a ", "a"]));
    let declaration = |kind| {
        let storage = ValueTypeStorageLifetime::pure();
        FunctionValueType::try_from_value(
            ValueTypeRef::try_new(
                ValueKind::BoundedCharacter(CharacterType::new(kind, 3).unwrap()),
                false,
                storage.clone(),
            )
            .unwrap(),
            ValueLayout::try_new(chars.data_type(), storage).unwrap(),
        )
        .unwrap()
    };
    for (kind, expected) in [
        (
            novarocks_scalar_types::CharacterKind::Char,
            KeyComparison::True,
        ),
        (
            novarocks_scalar_types::CharacterKind::Varchar,
            KeyComparison::False,
        ),
    ] {
        let op = PreparedKeyOperations::prepare_observed(
            &declaration(kind),
            KeyRelation::Identical,
            &mut work,
        )
        .unwrap();
        let chars = op.bind_observed(&chars, KeyRows::All, &mut work).unwrap();
        assert_eq!(
            op.compare_observed(&chars, 0, &chars, 1, &mut growth, &mut work)
                .unwrap(),
            expected
        );
        if expected == KeyComparison::True {
            assert_eq!(
                op.hash_observed(&chars, 0, &mut work).unwrap(),
                op.hash_observed(&chars, 1, &mut work).unwrap()
            );
        }
    }
    let bytes: ArrayRef =
        Arc::new(FixedSizeBinaryArray::try_from_iter([[0u8; 16]].into_iter()).unwrap());
    let plain = prepared(&bytes, KeyRelation::Identical);
    let uuid = PreparedKeyOperations::prepare_observed(
        &FunctionValueType::try_with_logical_type(
            DataType::FixedSizeBinary(16),
            false,
            ValueLogicalType::Uuid,
        )
        .unwrap(),
        KeyRelation::Identical,
        &mut work,
    )
    .unwrap();
    let physical = plain
        .bind_observed(&bytes, KeyRows::All, &mut work)
        .unwrap();
    let nominal = uuid.bind_observed(&bytes, KeyRows::All, &mut work).unwrap();
    assert!(matches!(
        plain.compare_observed(&physical, 0, &nominal, 0, &mut growth, &mut work),
        Err(ValueFailure::Value(ValueError::Invariant(
            ValueViolation::Layout
        )))
    ));
}

#[test]
fn precise_temporal_identity_uses_the_instant_and_the_full_fraction() {
    use novarocks_scalar_types::{
        TemporalCarrier, TemporalMicros, TemporalPrecision, TemporalType, TemporalValue,
        TimeZoneKey,
    };
    let temporal = TemporalType::TimestampWithTimeZone(TemporalPrecision::PICOSECONDS);
    let encoded = |fraction, zone| {
        let value = TemporalValue::TimestampWithTimeZone {
            instant: TemporalMicros::new(-1, fraction).unwrap(),
            zone,
        };
        let TemporalCarrier::ZonedTimestamp(bytes) = value.to_carrier(temporal).unwrap() else {
            panic!("expected zoned timestamp");
        };
        bytes
    };
    let values: ArrayRef = Arc::new(
        FixedSizeBinaryArray::try_from_iter(
            [
                encoded(7, TimeZoneKey::UTC),
                encoded(7, TimeZoneKey::from_offset_minutes(600).unwrap()),
                encoded(8, TimeZoneKey::UTC),
            ]
            .into_iter(),
        )
        .unwrap(),
    );
    let storage = ValueTypeStorageLifetime::pure();
    let declaration = FunctionValueType::try_from_value(
        ValueTypeRef::try_new(ValueKind::Temporal(temporal), false, storage.clone()).unwrap(),
        ValueLayout::try_new(&temporal.carrier(), storage).unwrap(),
    )
    .unwrap();
    for relation in [KeyRelation::Equal, KeyRelation::Identical] {
        let op =
            PreparedKeyOperations::prepare_observed(&declaration, relation, &mut work).unwrap();
        let values = op.bind_observed(&values, KeyRows::All, &mut work).unwrap();
        assert_eq!(
            op.compare_observed(&values, 0, &values, 1, &mut growth, &mut work)
                .unwrap(),
            KeyComparison::True,
        );
        assert_eq!(
            op.hash_observed(&values, 0, &mut work).unwrap(),
            op.hash_observed(&values, 1, &mut work).unwrap()
        );
        assert_eq!(
            op.compare_observed(&values, 0, &values, 2, &mut growth, &mut work)
                .unwrap(),
            KeyComparison::False,
        );
    }
}

#[test]
fn map_match_scratch_and_wide_leaf_checks_preserve_original_failures() {
    let map = map(
        Arc::new(Int32Array::from(vec![4])),
        Arc::new(Int32Array::from(vec![1])),
    );
    let operations = prepared(&map, KeyRelation::Identical);
    let map = operations
        .bind_observed(&map, KeyRows::All, &mut work)
        .unwrap();
    assert!(matches!(
        operations.compare_observed(&map, 0, &map, 0, &mut |_| Err("growth"), &mut |_| Ok(())),
        Err(ValueFailure::Caller("growth"))
    ));
    let wide: ArrayRef = Arc::new(StringArray::from(vec!["x".repeat(BYTE_BLOCK * 3)]));
    let operations = prepared(&wide, KeyRelation::Equal);
    let wide = operations
        .bind_observed(&wide, KeyRows::All, &mut work)
        .unwrap();
    let mut blocks = 0;
    assert!(matches!(
        operations.compare_observed(&wide, 0, &wide, 0, &mut |_| Ok(()), &mut |len| {
            if len == BYTE_BLOCK {
                blocks += 1;
                if blocks == 2 {
                    return Err("cancel wide comparison");
                }
            }
            Ok(())
        }),
        Err(ValueFailure::Caller("cancel wide comparison"))
    ));
    assert_eq!(blocks, 2);
}

#[test]
fn explicit_variant_leaf_keeps_nested_nulls_and_matchability_distinct() {
    use crate::variant::{Primitive, ValueKind as VariantKind};
    use arrow_array::LargeBinaryArray;

    let storage = ValueTypeStorageLifetime::pure();
    let item = ValueTypeRef::try_new(
        ValueKind::Nominal(ValueLogicalType::Variant),
        true,
        storage.clone(),
    )
    .unwrap();
    let declaration = ValueTypeRef::try_new(ValueKind::List(item), false, storage.clone()).unwrap();
    let first = [4, 0, 0, 0, 1, 0, 0, 0];
    let second = [4, 0, 0, 0, 1, 0, 0, 4];
    let children: ArrayRef = Arc::new(LargeBinaryArray::from(vec![
        Some(first.as_slice()),
        None,
        Some(second.as_slice()),
        Some(second.as_slice()),
    ]));
    let field = Arc::new(Field::new("item", DataType::LargeBinary, true));
    let input: ArrayRef = Arc::new(ListArray::new(
        field,
        OffsetBuffer::from_lengths([1, 1, 1, 1]),
        children,
        None,
    ));
    let declaration = FunctionValueType::try_from_value(
        declaration,
        ValueLayout::try_new(input.data_type(), storage).unwrap(),
    )
    .unwrap();

    assert!(matches!(
        PreparedKeyOperations::prepare_observed(&declaration, KeyRelation::Identical, &mut work),
        Err(KeyPreparationFailure::Unsupported(
            UnsupportedKeyType::Variant
        )),
    ));
    let operation = PreparedKeyOperations::prepare_with_variant_leaves_observed(
        &declaration,
        KeyRelation::Equal,
        true,
        &mut work,
    )
    .unwrap();
    let input = operation
        .bind_observed(&input, KeyRows::All, &mut work)
        .unwrap();
    let mut equal = |a: VariantRef<'_>, b: VariantRef<'_>, _: &mut Work<'_, Infallible>| {
        Ok(
            matches!(a.value().kind(), VariantKind::Primitive(Primitive::Null))
                && matches!(b.value().kind(), VariantKind::Primitive(Primitive::Null)),
        )
    };
    assert_eq!(
        operation
            .compare_in_with_variant(&input, &input, (0, 1), &Global, &mut work, &mut equal)
            .unwrap(),
        KeyComparison::Unknown,
    );
    assert_eq!(
        operation
            .compare_in_with_variant(&input, &input, (2, 3), &Global, &mut work, &mut equal)
            .unwrap(),
        KeyComparison::False,
    );
    let mut hash = |value: VariantRef<'_>, _: &mut Work<'_, Infallible>| {
        Ok(KeyHash {
            hash: 17,
            matchable: matches!(
                value.value().kind(),
                VariantKind::Primitive(Primitive::Null)
            ),
        })
    };
    assert!(
        operation
            .hash_with_variant(&input, 0, &mut work, &mut hash)
            .unwrap()
            .matchable
    );
    assert!(
        operation
            .hash_with_variant(&input, 1, &mut work, &mut hash)
            .unwrap()
            .matchable
    );
    assert!(
        !operation
            .hash_with_variant(&input, 2, &mut work, &mut hash)
            .unwrap()
            .matchable
    );
}

#[test]
fn checked_pair_preserves_each_coverage_and_skips_rechecking_wide_domains() {
    let width = 320;
    let fields = (0..width)
        .map(|i| Field::new(format!("field_{i}"), DataType::Int32, false))
        .collect::<Vec<_>>();
    let shared_zeros: ArrayRef = Arc::new(Int32Array::from(vec![0, 0, 0]));
    let mut columns = vec![shared_zeros; width];
    columns[0] = Arc::new(Int32Array::from(vec![0, 1, 1]));
    columns[width - 1] = Arc::new(Int32Array::from(vec![2, 2, 3]));
    let values: ArrayRef = Arc::new(StructArray::new(fields.into(), columns, None));
    let lhs = prepared(&values, KeyRelation::Equal);
    let rhs = prepared(&values, KeyRelation::Equal);
    let other = prepared(&values, KeyRelation::Identical);
    let mut selection = SelectionSet::try_new(3).unwrap();
    selection.insert(1).unwrap();
    let mut phases = [0_usize; 3];
    for _ in 0..2 {
        let mut units = [0_usize; 3];
        let left = lhs
            .bind_observed(&values, KeyRows::Range(0..2), &mut |n| {
                units[0] += n;
                Ok::<_, Infallible>(())
            })
            .unwrap();
        let right = rhs
            .bind_observed(&values, KeyRows::Selected(&selection), &mut |n| {
                units[1] += n;
                Ok::<_, Infallible>(())
            })
            .unwrap();
        assert!(
            other
                .pair_observed(left.clone(), right.clone(), &mut work)
                .is_err()
        );
        let pair = lhs
            .pair_observed(left, right, &mut |n| {
                units[2] += n;
                Ok::<_, Infallible>(())
            })
            .unwrap();
        assert!(units.iter().all(|n| *n > 0));
        if phases[0] != 0 {
            assert_eq!(phases, units);
        }
        phases = units;
        for (l, expected, fields) in [
            (0, KeyComparison::False, 1),
            (1, KeyComparison::True, width),
        ] {
            let mut visited = 0;
            assert_eq!(
                pair.compare_observed(l, 1, &mut growth, &mut |n| {
                    visited += n;
                    Ok(())
                })
                .unwrap(),
                expected
            );
            // Each visited root and field contributes one read per side.
            assert_eq!(visited, 2 * (1 + fields));
        }
        assert!(pair.compare_observed(2, 1, &mut growth, &mut work).is_err());
        assert!(pair.compare_observed(1, 0, &mut growth, &mut work).is_err());
    }
}

/// What an aggregate keeps of one input value, written out by each case.
enum Saved {
    Boolean(bool),
    Signed(i64),
    Float32(f32),
    Float64(f64),
    Decimal128(i128),
    Decimal256([u8; 32]),
    Bytes(&'static [u8]),
    Fixed16([u8; 16]),
    Temporal(novarocks_scalar_types::TemporalValue),
    List(Vec<Option<Saved>>),
    Struct(Vec<Option<Saved>>),
    Map(Vec<(Option<Saved>, Option<Saved>)>),
}

impl RetainedKeyValue for Saved {
    fn contents(&self, _: Option<KeyLeaf>) -> Result<RetainedKeyContents<'_>, ValueError> {
        use RetainedKeyContents as Contents;
        Ok(match self {
            Self::Boolean(value) => Contents::Boolean(*value),
            Self::Signed(value) => Contents::Signed(*value),
            Self::Float32(value) => Contents::Float32(*value),
            Self::Float64(value) => Contents::Float64(*value),
            Self::Decimal128(value) => Contents::Decimal128(*value),
            Self::Decimal256(value) => Contents::Decimal256(*value),
            Self::Bytes(value) => Contents::Bytes(value),
            Self::Fixed16(value) => Contents::Fixed16(*value),
            Self::Temporal(value) => Contents::Temporal(*value),
            Self::List(items) => Contents::List(items.len()),
            Self::Struct(fields) => Contents::Struct(fields.len()),
            Self::Map(entries) => Contents::Map(entries.len()),
        })
    }

    fn child(&self, kind: RetainedKeyChild, index: usize) -> Option<&dyn RetainedKeyValue> {
        let child = match (self, kind) {
            (Self::List(items), RetainedKeyChild::Item)
            | (Self::Struct(items), RetainedKeyChild::Field) => &items[index],
            (Self::Map(entries), RetainedKeyChild::MapKey) => &entries[index].0,
            (Self::Map(entries), RetainedKeyChild::MapValue) => &entries[index].1,
            _ => panic!("child kind differs from the saved value"),
        };
        child.as_ref().map(|value| value as &dyn RetainedKeyValue)
    }
}

/// `classes[row]` names the group each row belongs to.
fn assert_retained_matches_input(
    declaration: &FunctionValueType,
    array: ArrayRef,
    saved: Vec<Saved>,
    classes: &[usize],
) {
    assert_eq!((array.len(), classes.len()), (saved.len(), saved.len()));
    let operations =
        PreparedKeyOperations::prepare_observed(declaration, KeyRelation::Identical, &mut work)
            .unwrap();
    let values = operations
        .bind_observed(&array, KeyRows::All, &mut work)
        .unwrap();
    for (row, value) in saved.iter().enumerate() {
        assert_eq!(
            operations.hash_observed(&values, row, &mut work).unwrap(),
            operations.hash_retained_observed(value, &mut work).unwrap(),
            "{declaration:?} hash at {row}"
        );
        for other in 0..array.len() {
            let expected = KeyComparison::from(classes[row] == classes[other]);
            let mixed = operations
                .compare_input_with_retained(&values, other, value, &Global, &mut work)
                .unwrap();
            let columns = operations
                .compare_observed(&values, other, &values, row, &mut growth, &mut work)
                .unwrap();
            assert_eq!(
                (mixed, columns),
                (expected, expected),
                "{declaration:?} input {other} against saved {row}"
            );
        }
    }
}

#[test]
fn input_rows_compare_with_saved_leaves_as_they_do_with_each_other() {
    use arrow_array::BinaryArray;
    use novarocks_scalar_types::{
        TemporalMicros, TemporalPrecision, TemporalType, TemporalValue, TimeZoneKey,
    };
    let plain = |array: &ArrayRef| FunctionValueType::new(array.data_type().clone(), true);
    let mut cases: Vec<(ArrayRef, Vec<Saved>, Vec<usize>)> = vec![
        (
            Arc::new(BooleanArray::from(vec![true, false, true])),
            vec![
                Saved::Boolean(true),
                Saved::Boolean(false),
                Saved::Boolean(true),
            ],
            vec![0, 1, 0],
        ),
        (
            Arc::new(Float32Array::from(vec![
                0.0,
                -0.0,
                f32::NAN,
                f32::from_bits(0xffc0_0001),
                1.5,
            ])),
            vec![
                Saved::Float32(0.0),
                Saved::Float32(-0.0),
                Saved::Float32(f32::NAN),
                Saved::Float32(f32::from_bits(0xffc0_0001)),
                Saved::Float32(1.5),
            ],
            vec![0, 0, 1, 1, 2],
        ),
        (
            Arc::new(Float64Array::from(vec![
                0.0,
                -0.0,
                f64::NAN,
                f64::from_bits(0xfff8_0000_0000_0001),
                1.5,
            ])),
            vec![
                Saved::Float64(0.0),
                Saved::Float64(-0.0),
                Saved::Float64(f64::NAN),
                Saved::Float64(f64::from_bits(0xfff8_0000_0000_0001)),
                Saved::Float64(1.5),
            ],
            vec![0, 0, 1, 1, 2],
        ),
        (
            Arc::new(
                Decimal128Array::from(vec![125, -125, 125])
                    .with_precision_and_scale(20, 2)
                    .unwrap(),
            ),
            vec![
                Saved::Decimal128(125),
                Saved::Decimal128(-125),
                Saved::Decimal128(125),
            ],
            vec![0, 1, 0],
        ),
        (
            Arc::new(
                Decimal256Array::from(vec![
                    arrow_buffer::i256::from_i128(7),
                    arrow_buffer::i256::from_i128(-7),
                ])
                .with_precision_and_scale(50, 2)
                .unwrap(),
            ),
            vec![
                Saved::Decimal256(arrow_buffer::i256::from_i128(7).to_le_bytes()),
                Saved::Decimal256(arrow_buffer::i256::from_i128(-7).to_le_bytes()),
            ],
            vec![0, 1],
        ),
        (
            Arc::new(StringArray::from(vec!["a", "", "a "])),
            vec![Saved::Bytes(b"a"), Saved::Bytes(b""), Saved::Bytes(b"a ")],
            vec![0, 1, 2],
        ),
        (
            Arc::new(BinaryArray::from(vec![&[0_u8, 1][..], &[0], &[0, 1]])),
            vec![
                Saved::Bytes(&[0, 1]),
                Saved::Bytes(&[0]),
                Saved::Bytes(&[0, 1]),
            ],
            vec![0, 1, 0],
        ),
    ];
    let signed: [ArrayRef; 7] = [
        Arc::new(Int8Array::from(vec![-1, 2, -1])),
        Arc::new(Int16Array::from(vec![-1, 2, -1])),
        Arc::new(Int32Array::from(vec![-1, 2, -1])),
        Arc::new(Int64Array::from(vec![-1, 2, -1])),
        Arc::new(Date32Array::from(vec![-1, 2, -1])),
        Arc::new(TimestampMillisecondArray::from(vec![-1, 2, -1])),
        Arc::new(TimestampMicrosecondArray::from(vec![-1, 2, -1])),
    ];
    for array in signed {
        cases.push((
            array,
            vec![Saved::Signed(-1), Saved::Signed(2), Saved::Signed(-1)],
            vec![0, 1, 0],
        ));
    }
    for (array, saved, classes) in cases {
        assert_retained_matches_input(&plain(&array), array, saved, &classes);
    }

    // A column lends these sixteen bytes. A retained value holds them inline.
    let mut other = [0_u8; 16];
    other[15] = 1;
    let mut first = [0_u8; 16];
    first[0] = 0x80;
    for nominal in [
        ValueLogicalType::Uuid,
        ValueLogicalType::IpAddress,
        ValueLogicalType::LargeInt,
    ] {
        let array: ArrayRef = Arc::new(
            FixedSizeBinaryArray::try_from_iter([first, other, first].into_iter()).unwrap(),
        );
        assert_retained_matches_input(
            &FunctionValueType::try_with_logical_type(array.data_type().clone(), true, nominal)
                .unwrap(),
            array,
            vec![
                Saved::Fixed16(first),
                Saved::Fixed16(other),
                Saved::Fixed16(first),
            ],
            &[0, 1, 0],
        );
    }

    let chars: ArrayRef = Arc::new(StringArray::from(vec!["a ", "a", "b"]));
    let storage = ValueTypeStorageLifetime::pure();
    let character = CharacterType::new(novarocks_scalar_types::CharacterKind::Char, 3).unwrap();
    assert_retained_matches_input(
        &FunctionValueType::try_from_value(
            ValueTypeRef::try_new(
                ValueKind::BoundedCharacter(character),
                false,
                storage.clone(),
            )
            .unwrap(),
            ValueLayout::try_new(chars.data_type(), storage).unwrap(),
        )
        .unwrap(),
        chars,
        vec![Saved::Bytes(b"a "), Saved::Bytes(b"a"), Saved::Bytes(b"b")],
        &[0, 0, 1],
    );

    let temporal = TemporalType::TimestampWithTimeZone(TemporalPrecision::PICOSECONDS);
    let instants = [
        (7, TimeZoneKey::UTC),
        (7, TimeZoneKey::from_offset_minutes(600).unwrap()),
        (8, TimeZoneKey::UTC),
    ]
    .map(|(fraction, zone)| TemporalValue::TimestampWithTimeZone {
        instant: TemporalMicros::new(-1, fraction).unwrap(),
        zone,
    });
    let bytes = instants.map(|value| {
        let novarocks_scalar_types::TemporalCarrier::ZonedTimestamp(bytes) =
            value.to_carrier(temporal).unwrap()
        else {
            panic!("expected zoned timestamp");
        };
        bytes
    });
    let storage = ValueTypeStorageLifetime::pure();
    assert_retained_matches_input(
        &FunctionValueType::try_from_value(
            ValueTypeRef::try_new(ValueKind::Temporal(temporal), false, storage.clone()).unwrap(),
            ValueLayout::try_new(&temporal.carrier(), storage).unwrap(),
        )
        .unwrap(),
        Arc::new(FixedSizeBinaryArray::try_from_iter(bytes.into_iter()).unwrap()),
        instants.map(Saved::Temporal).into(),
        &[0, 0, 1],
    );
}

#[test]
fn input_rows_compare_with_saved_nested_values_and_keep_the_null_group() {
    let int = |value| Some(Saved::Signed(value));
    let list = lists(vec![
        [Some(1), None],
        [Some(1), None],
        [None, Some(1)],
        [Some(1), Some(2)],
    ]);
    assert_retained_matches_input(
        &FunctionValueType::new(list.data_type().clone(), true),
        list,
        vec![
            Saved::List(vec![int(1), None]),
            Saved::List(vec![int(1), None]),
            Saved::List(vec![None, int(1)]),
            Saved::List(vec![int(1), int(2)]),
        ],
        &[0, 0, 1, 2],
    );

    let row: ArrayRef = Arc::new(StructArray::new(
        Fields::from(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Utf8, true),
        ]),
        vec![
            Arc::new(Int32Array::from(vec![Some(1), Some(1), None, None])),
            Arc::new(StringArray::from(vec![None, None, None, Some("")])),
        ],
        None,
    ));
    assert_retained_matches_input(
        &FunctionValueType::new(row.data_type().clone(), true),
        row,
        vec![
            Saved::Struct(vec![int(1), None]),
            Saved::Struct(vec![int(1), None]),
            Saved::Struct(vec![None, None]),
            Saved::Struct(vec![None, Some(Saved::Bytes(b""))]),
        ],
        &[0, 0, 1, 2],
    );

    // {1:11,2:NULL}, {2:NULL,1:11}, {1:NULL,2:11} and an empty map.
    let maps = map_with_offsets(
        Arc::new(Int32Array::from(vec![1, 2, 2, 1, 1, 2])),
        Arc::new(Int32Array::from(vec![
            Some(11),
            None,
            None,
            Some(11),
            None,
            Some(11),
        ])),
        [2, 2, 2, 0],
        None,
    );
    assert_retained_matches_input(
        &FunctionValueType::new(maps.data_type().clone(), true),
        maps.clone(),
        vec![
            Saved::Map(vec![(int(1), int(11)), (int(2), None)]),
            Saved::Map(vec![(int(2), None), (int(1), int(11))]),
            Saved::Map(vec![(int(1), None), (int(2), int(11))]),
            Saved::Map(vec![]),
        ],
        &[0, 0, 1, 2],
    );

    // A top-level NULL input is not the same as any saved value.
    let nullable: ArrayRef = Arc::new(Int32Array::from(vec![None, Some(0)]));
    let operations = prepared(&nullable, KeyRelation::Identical);
    let values = operations
        .bind_observed(&nullable, KeyRows::All, &mut work)
        .unwrap();
    for (input, expected) in [(0, KeyComparison::False), (1, KeyComparison::True)] {
        assert_eq!(
            operations
                .compare_input_with_retained(&values, input, &Saved::Signed(0), &Global, &mut work)
                .unwrap(),
            expected
        );
    }
}
