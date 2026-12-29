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

//! Private preparations and controlled sealing expose representative bits,
//! root nullability and exact equality before and after changing writers.
use super::content_tests::{FIRST_NAN, float_bits, nested, prepared};
use super::export_tests::{failure, index, intern};
use super::*;
use arrow::datatypes::Field;
use arrow_buffer::NullBuffer;

#[test]
fn nested_temporal_grouping_keeps_the_first_observed_zone_through_compaction() {
    use novarocks_scalar_types::{
        TemporalCarrier, TemporalMicros, TemporalPrecision, TemporalType, TemporalValue,
        TimeZoneKey, ValueField, ValueKind, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime,
    };
    let declaration = TemporalType::TimestampWithTimeZone(TemporalPrecision::PICOSECONDS);
    let timestamp = TemporalMicros::from_picos(-1).unwrap();
    let shanghai = TimeZoneKey::parse("Asia/Shanghai").unwrap();
    let payload = |zone| {
        let value = TemporalValue::TimestampWithTimeZone {
            instant: timestamp,
            zone,
        };
        let TemporalCarrier::ZonedTimestamp(bytes) = value.to_carrier(declaration).unwrap() else {
            panic!("unexpected carrier");
        };
        bytes
    };
    let first = payload(shanghai);
    let second = payload(TimeZoneKey::UTC);
    // Invalid hidden bits must never be interpreted as an actual timestamp.
    let hidden = [u8::MAX; 14];
    let child = FixedSizeBinaryArray::try_from_iter(
        [first.as_slice(), second.as_slice(), hidden.as_slice()].into_iter(),
    )
    .unwrap();
    let fields = vec![Arc::new(Field::new("ts", declaration.carrier(), false))].into();
    let array: ArrayRef = Arc::new(StructArray::new(
        fields,
        vec![Arc::new(child)],
        Some(NullBuffer::from(vec![true, true, false])),
    ));
    let storage = ValueTypeStorageLifetime::pure();
    let child =
        ValueTypeRef::try_new(ValueKind::Temporal(declaration), false, storage.clone()).unwrap();
    let root = ValueTypeRef::try_new(
        ValueKind::Struct(vec![ValueField::new("ts", child, storage.clone())].into()),
        true,
        storage.clone(),
    )
    .unwrap();
    let ty = FunctionValueType::try_from_value(
        root,
        ValueLayout::try_new(array.data_type(), storage).unwrap(),
    )
    .unwrap();

    for (equality, expected) in [
        (KeyEquality::SqlGrouping(NullPolicy::Equal), [0, 0, 1]),
        (KeyEquality::ResultContent, [0, 1, 2]),
    ] {
        let (owner, tracker) = owner_with_tracker();
        let types = std::slice::from_ref(&ty);
        let spec =
            KeySpec::with_equalities(types, &[equality], owner.as_ref(), &|| Ok(())).unwrap();
        let keys = input(
            std::slice::from_ref(&array),
            types,
            &[0, 1, 2],
            owner.as_ref(),
        );
        let mut index = KeyIndex::new(
            spec.clone(),
            IndexPurpose::KeyIds,
            tracker.clone(),
            owner.as_ref(),
        )
        .unwrap();
        let hashes = hash(&keys, &spec, index.policy(), owner.as_ref());
        if equality != KeyEquality::ResultContent {
            assert_eq!(hashes.hash(0).unwrap(), hashes.hash(1).unwrap());
        }
        let hashes = hashes.with_hashes_for_test(&[0; 3]);
        let values = prepared(&spec, &keys, &tracker, owner.as_ref());
        let matches = expected.map(|id| KeyMatch::Found(KeyId(id)));
        assert_eq!(
            index
                .intern_batch(&values, &hashes, owner.as_ref(), &CopyControl)
                .unwrap()
                .matches(),
            matches
        );
        index.seal(owner.as_ref(), &CopyControl).unwrap();
        assert_eq!(
            index
                .probe_batch(&values, &hashes, owner.as_ref(), &CopyControl)
                .unwrap()
                .matches(),
            matches
        );
        let output = index
            .export_keys(&[KeyId(0)], types, owner.as_ref(), &CopyControl)
            .unwrap();
        let row = output.arrays()[0]
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let leaf = row
            .column(0)
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .unwrap();
        assert_eq!(leaf.value(0), first);
    }
}

#[test]
fn content_and_grouping_classify_zero_nan_and_parent_null_through_storage_and_compaction() {
    for kind in 0..4 {
        for equality in [
            KeyEquality::SqlGrouping(NullPolicy::Equal),
            KeyEquality::ResultContent,
        ] {
            let (owner, tracker) = owner_with_tracker();
            let array = nested(kind);
            let ty = FunctionValueType::new(array.data_type().clone(), true);
            let spec = KeySpec::with_equalities(
                std::slice::from_ref(&ty),
                &[equality],
                owner.as_ref(),
                &|| Ok(()),
            )
            .unwrap();
            let keys = input(
                &[array],
                std::slice::from_ref(&ty),
                &[0, 1, 2, 3, 4, 5],
                owner.as_ref(),
            );
            let mut index = KeyIndex::new(
                spec.clone(),
                IndexPurpose::KeyIds,
                tracker.clone(),
                owner.as_ref(),
            )
            .unwrap();
            let normal = hash(&keys, &spec, index.policy(), owner.as_ref());
            let expected = if equality == KeyEquality::ResultContent {
                [0, 1, 2, 2, 3, 3]
            } else {
                [0, 0, 1, 1, 2, 2]
            };
            for a in 0..6 {
                for b in 0..6 {
                    if expected[a] == expected[b] {
                        assert_eq!(normal.hash(a).unwrap(), normal.hash(b).unwrap());
                    }
                }
            }
            // A deliberate local collision proves the exact comparison and stored
            // representative paths rather than merely trusting different hashes.
            let hashes = normal.with_hashes_for_test(&[0; 6]);
            let values = prepared(&spec, &keys, &tracker, owner.as_ref());
            let found = index
                .intern_batch(&values, &hashes, owner.as_ref(), &CopyControl)
                .unwrap();
            assert_eq!(
                found.matches(),
                expected.map(|id| KeyMatch::Found(KeyId(id))),
                "kind={kind}, policy={equality:?}"
            );
            let mut compared = [0; 6];
            super::super::pairs::compare_prepared_pairs(
                &values,
                &[0, 0, 2, 2, 4, 4],
                &values,
                &[0, 1, 2, 3, 4, 5],
                &mut compared,
                owner.as_ref(),
                &|| Ok(()),
            )
            .unwrap();
            assert_eq!(
                compared,
                [
                    1,
                    u8::from(equality != KeyEquality::ResultContent),
                    1,
                    1,
                    1,
                    1
                ]
            );
            index.seal(owner.as_ref(), &CopyControl).unwrap();
            assert_eq!(
                index
                    .probe_batch(&values, &hashes, owner.as_ref(), &CopyControl)
                    .unwrap()
                    .matches(),
                found.matches()
            );
            if equality == KeyEquality::ResultContent {
                let exported = index
                    .export_keys(
                        &[KeyId(0), KeyId(1), KeyId(2), KeyId(3)],
                        std::slice::from_ref(&ty),
                        owner.as_ref(),
                        &CopyControl,
                    )
                    .unwrap();
                assert_eq!(
                    (0..4)
                        .map(|row| float_bits(&exported.arrays()[0], row))
                        .collect::<Vec<_>>(),
                    vec![Some((-0.0f64).to_bits()), Some(0), Some(FIRST_NAN), None]
                );
            }
        }
    }
}

#[test]
fn one_content_index_matches_original_and_dictionary_string_carriers() {
    let (owner, tracker) = owner_with_tracker();
    let expected = FunctionValueType::new(DataType::Utf8, true);
    let spec = KeySpec::with_equalities(
        std::slice::from_ref(&expected),
        &[KeyEquality::ResultContent],
        owner.as_ref(),
        &|| Ok(()),
    )
    .unwrap();
    let mut index = KeyIndex::new(
        spec.clone(),
        IndexPurpose::KeyIds,
        tracker.clone(),
        owner.as_ref(),
    )
    .unwrap();
    let carriers: Vec<(ArrayRef, DataType)> = vec![
        (
            Arc::new(StringArray::from(vec![Some("abc"), None, Some("abc")])),
            DataType::Utf8,
        ),
        (
            Arc::new(LargeStringArray::from(vec![Some("abc"), None, Some("abc")])),
            DataType::LargeUtf8,
        ),
        (
            Arc::new(StringViewArray::from(vec![Some("abc"), None, Some("abc")])),
            DataType::Utf8View,
        ),
        (
            Arc::new(
                DictionaryArray::<Int32Type>::try_new(
                    Int32Array::from(vec![1, 0, 1]),
                    Arc::new(StringArray::from(vec![None, Some("abc")])),
                )
                .unwrap(),
            ),
            DataType::Utf8,
        ),
    ];
    let mut same_hashes = None;
    for (array, data_type) in carriers {
        let actual = FunctionValueType::new(data_type, true);
        let keys = input(&[array], &[actual], &[0, 1, 2], owner.as_ref());
        let hashes = hash(&keys, &spec, index.policy(), owner.as_ref());
        let actual_hashes = (0..3).map(|i| hashes.hash(i).unwrap()).collect::<Vec<_>>();
        if let Some(expected) = &same_hashes {
            assert_eq!(&actual_hashes, expected);
        } else {
            same_hashes = Some(actual_hashes);
        }
        let values = prepared(&spec, &keys, &tracker, owner.as_ref());
        assert_eq!(
            index
                .intern_batch(&values, &hashes, owner.as_ref(), &CopyControl)
                .unwrap()
                .matches(),
            [
                KeyMatch::Found(KeyId(0)),
                KeyMatch::Found(KeyId(1)),
                KeyMatch::Found(KeyId(0))
            ]
        );
        index.seal(owner.as_ref(), &CopyControl).unwrap();
    }
}

#[test]
fn unordered_map_grouping_keeps_the_actual_representative_and_other_domains() {
    use crate::exec::hash_table::key_builder::permuted_map_fixture;

    let maps = permuted_map_fixture();
    let array: ArrayRef = Arc::new(StructArray::new(
        vec![Field::new("m", maps.data_type().clone(), true)].into(),
        vec![maps],
        None,
    ));
    let types = [FunctionValueType::new(array.data_type().clone(), false)];
    let (owner, tracker) = owner_with_tracker();
    let check = || Ok(());
    for (spec, ids) in [
        (
            KeySpec::for_grouping(&types, owner.as_ref(), &check).unwrap(),
            [0, 0, 1, 2],
        ),
        (
            KeySpec::new(&types, &[NullPolicy::Equal], owner.as_ref(), &check).unwrap(),
            [0, 1, 2, 3],
        ),
        (
            KeySpec::with_equalities(
                &types,
                &[KeyEquality::ResultContent],
                owner.as_ref(),
                &check,
            )
            .unwrap(),
            [0, 1, 2, 3],
        ),
    ] {
        let keys = input(
            std::slice::from_ref(&array),
            &types,
            &[0, 1, 2, 3],
            owner.as_ref(),
        );
        let mut index = KeyIndex::new(
            spec.clone(),
            IndexPurpose::KeyIds,
            tracker.clone(),
            owner.as_ref(),
        )
        .unwrap();
        let hashes = hash(&keys, &spec, index.policy(), owner.as_ref());
        let values = prepared(&spec, &keys, &tracker, owner.as_ref());
        if ids[0] == ids[1] {
            assert_eq!(hashes.hash(0).unwrap(), hashes.hash(1).unwrap());
            let first = values
                .encode_component_row::<false, false>(0, 0, &check)
                .unwrap();
            let second = values
                .encode_component_row::<false, false>(0, 1, &check)
                .unwrap();
            assert_eq!(first, second);
            assert_ne!(
                first,
                values
                    .encode_component_row::<false, false>(0, 2, &check)
                    .unwrap()
            );
            let mut compared = [0; 3];
            super::super::pairs::compare_prepared_pairs(
                &values,
                &[0, 0, 0],
                &values,
                &[0, 1, 2],
                &mut compared,
                owner.as_ref(),
                &check,
            )
            .unwrap();
            assert_eq!(compared, [1, 1, 0]);
        }
        let collisions = hashes.with_hashes_for_test(&[7; 4]);
        let matches = ids.map(|id| KeyMatch::Found(KeyId(id)));
        assert_eq!(
            index
                .intern_batch(&values, &collisions, owner.as_ref(), &CopyControl)
                .unwrap()
                .matches(),
            matches
        );
        index.seal(owner.as_ref(), &CopyControl).unwrap();
        assert_eq!(
            index
                .probe_batch(&values, &collisions, owner.as_ref(), &CopyControl)
                .unwrap()
                .matches(),
            matches
        );

        let output = index
            .export_keys(&[KeyId(0)], &types, owner.as_ref(), &CopyControl)
            .unwrap();
        let outer = output.arrays()[0]
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let map = outer.column(0).as_any().downcast_ref::<MapArray>().unwrap();
        let map_keys = map.keys().as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(map_keys.values(), &[2, 1]);
        if ids[0] == ids[1] {
            let values = map
                .values()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            assert!(values.is_null(0));
            assert_eq!(values.value(1).to_bits(), (-0.0_f64).to_bits());
        }
    }
}

#[test]
fn exported_null_carrier_cannot_be_signed_as_required_and_survives_compaction() {
    let (owner, tracker) = owner_with_tracker();
    let ty = FunctionValueType::new(DataType::Null, true);
    let mut index = index(std::slice::from_ref(&ty), owner.as_ref(), &tracker);
    intern(
        &mut index,
        &[Arc::new(NullArray::new(3))],
        std::slice::from_ref(&ty),
        &[2, 0, 2, 1],
        owner.as_ref(),
        &tracker,
    );
    assert_eq!(index.len(), 1);
    index.seal(owner.as_ref(), &CopyControl).unwrap();
    let error = failure(index.export_keys(
        &[KeyId(0)],
        &[FunctionValueType::new(DataType::Null, false)],
        owner.as_ref(),
        &CopyControl,
    ));
    assert_value_failure(&error, novarocks_value_arrays::ValueViolation::RequiredNull);
    let output = index
        .export_keys(&[KeyId(0), KeyId(0)], &[ty], owner.as_ref(), &CopyControl)
        .unwrap();
    assert_eq!(output.arrays()[0].len(), 2);
    assert_eq!(output.arrays()[0].logical_null_count(), 2);
    assert!(output.arrays()[0].nulls().is_none());
}

/// Six rows whose keys repeat, hide NULLs behind dictionary values and span
/// fixed, byte and complex representations.
fn repeated_key_page() -> (Vec<ArrayRef>, Vec<FunctionValueType>) {
    let item = Arc::new(Field::new("item", DataType::Int32, true));
    let arrays: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from(vec![
            Some(7),
            None,
            Some(7),
            Some(8),
            None,
            Some(7),
        ])),
        Arc::new(
            DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(vec![Some(0), None, Some(0), Some(1), Some(2), Some(0)]),
                Arc::new(StringArray::from(vec![
                    Some("a value longer than one inline view"),
                    Some("x"),
                    None,
                ])),
            )
            .unwrap(),
        ),
        Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>([
            Some(vec![Some(1), None]),
            None,
            Some(vec![Some(1), None]),
            Some(vec![]),
            None,
            Some(vec![Some(1), None]),
        ])),
    ];
    let types = vec![
        FunctionValueType::new(DataType::Int32, true),
        FunctionValueType::new(DataType::Utf8, true),
        FunctionValueType::new(DataType::List(item), true),
    ];
    (arrays, types)
}

#[test]
fn whole_page_and_explicit_full_domain_share_hashes_groups_nulls_and_exports() {
    let (arrays, types) = repeated_key_page();
    let rows = arrays[0].len();
    for nulls in [[NullPolicy::Equal; 3], [NullPolicy::Unmatchable; 3]] {
        let (owner, tracker) = owner_with_tracker();
        let owner = owner.as_ref();
        let spec = KeySpec::new(&types, &nulls, owner, &|| Ok(())).unwrap();
        let whole = KeyInput::whole_for_spec(
            &spec,
            &arrays,
            &types,
            rows,
            &mut ValueConversionContext::default(),
            owner,
            &|| Ok(()),
        )
        .unwrap();
        let explicit = |occurrences: &[usize]| {
            KeyInput::new_for_spec(
                &spec,
                &arrays,
                &types,
                &readable(rows),
                occurrences,
                &mut ValueConversionContext::default(),
                owner,
                &|| Ok(()),
            )
            .unwrap()
        };
        let policy = LocalHashPolicy::new(&spec, owner).unwrap();
        let expected = hash(&whole, &spec, &policy, owner);
        assert_eq!(whole.selected(), &readable(rows));
        assert!(whole.row(rows).is_err());

        // The same rows in physical order, permuted, repeated and omitted.
        for occurrences in [
            &[0, 1, 2, 3, 4, 5][..],
            &[5, 3, 1, 0, 4, 2],
            &[2, 2, 5, 0, 2],
            &[],
        ] {
            let input = explicit(occurrences);
            let hashes = hash(&input, &spec, &policy, owner);
            assert_eq!(hashes.len(), occurrences.len());
            for (occurrence, &row) in occurrences.iter().enumerate() {
                assert_eq!(input.row(occurrence).unwrap(), whole.row(row).unwrap());
                assert_eq!(
                    hashes.hash(occurrence).unwrap(),
                    expected.hash(row).unwrap()
                );
                assert_eq!(
                    hashes.participates(occurrence).unwrap(),
                    expected.participates(row).unwrap()
                );
            }
        }

        let physical = explicit(&[0, 1, 2, 3, 4, 5]);
        for components in [0..0, 0..1, 1..2, 2..3, 0..3] {
            for range in [0..rows, 2..5, 6..6] {
                let read = |input: &KeyInput| {
                    let mut nulls = vec![false; range.len()];
                    input
                        .component_range_root_nulls_observed(
                            components.clone(),
                            range.clone(),
                            &mut nulls,
                            &|| Ok(()),
                        )
                        .unwrap();
                    nulls
                };
                assert_eq!(read(&whole), read(&physical));
            }
        }
        assert!(
            whole
                .component_range_root_nulls_observed(0..1, 4..7, &mut [false; 3], &|| Ok(()))
                .is_err()
        );

        let group = |input: &KeyInput| {
            let mut index =
                KeyIndex::new(spec.clone(), IndexPurpose::KeyIds, tracker.clone(), owner).unwrap();
            let values = PreparedKeyBatch::from_captured(
                &spec,
                input,
                AggregateAllocator::new(tracker.clone()),
                &|| Ok(()),
            )
            .unwrap();
            let hashes = hash_batch(
                &values,
                index.policy(),
                &mut HashScratch::new(),
                owner,
                &|| Ok(()),
            )
            .unwrap();
            let interned = index
                .intern_batch(&values, &hashes, owner, &CopyControl)
                .unwrap();
            let matches = interned.matches().to_vec();
            let created: Vec<_> = interned
                .new_keys()
                .iter()
                .map(|key| (key.occurrence, key.row, key.id))
                .collect();
            let ids: Vec<_> = created.iter().map(|key| key.2).collect();
            index.seal(owner, &CopyControl).unwrap();
            let exported = index
                .export_keys(&ids, &types, owner, &CopyControl)
                .unwrap();
            (matches, created, index.len(), exported.arrays().to_vec())
        };
        let (matches, created, groups, exported) = group(&whole);
        let explicit = group(&physical);
        assert_eq!(
            (&matches, &created, groups),
            (&explicit.0, &explicit.1, explicit.2)
        );
        for (whole, explicit) in exported.iter().zip(&explicit.3) {
            assert_eq!(whole.to_data(), explicit.to_data());
        }
        if nulls[0] == NullPolicy::Equal {
            let ids = [0, 1, 0, 2, 1, 0].map(|id| KeyMatch::Found(KeyId(id)));
            assert_eq!(matches, ids);
            assert_eq!(groups, 3);
        } else {
            assert_eq!(groups, 2);
            for row in [1, 4] {
                assert!(!expected.participates(row).unwrap());
            }
        }
    }
}

#[test]
fn unreadable_rows_and_required_nulls_are_still_rejected_beside_the_whole_page_path() {
    let (owner, _) = owner_with_tracker();
    let owner = owner.as_ref();
    let bytes: ArrayRef = Arc::new(StringArray::from(vec![Some("kept"), None]));
    let hidden: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![1, 0]),
            Arc::new(StringArray::from(vec![None, Some("kept")])),
        )
        .unwrap(),
    );
    let fixed: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None]));
    for (array, carrier) in [
        (bytes, DataType::Utf8),
        (hidden, DataType::Utf8),
        (fixed, DataType::Int64),
    ] {
        let arrays = std::slice::from_ref(&array);
        let capture = |nullable: bool, selection: Option<(&SelectionSet, &[usize])>| {
            let types = [FunctionValueType::new(carrier.clone(), nullable)];
            let spec = KeySpec::new(&types, &[NullPolicy::Equal], owner, &|| Ok(())).unwrap();
            let conversions = &mut ValueConversionContext::default();
            match selection {
                None => {
                    KeyInput::whole_for_spec(&spec, arrays, &types, 2, conversions, owner, &|| {
                        Ok(())
                    })
                }
                Some((readable, rows)) => KeyInput::new_for_spec(
                    &spec,
                    arrays,
                    &types,
                    readable,
                    rows,
                    conversions,
                    owner,
                    &|| Ok(()),
                ),
            }
        };
        let first = ReachableRows::indices(2, &[0])
            .materialize(&mut |_| Ok::<_, ExecutionFailure>(()))
            .unwrap();
        assert!(capture(true, None).is_ok());
        assert_value_failure(
            &capture(false, None).err().unwrap(),
            ValueViolation::RequiredNull,
        );
        assert_value_failure(
            &capture(false, Some((&readable(2), &[0, 1]))).err().unwrap(),
            ValueViolation::RequiredNull,
        );
        // Only the selected rows answer for a required declaration.
        assert!(capture(false, Some((&first, &[0, 0]))).is_ok());
        assert_value_failure(
            &capture(true, Some((&first, &[1]))).err().unwrap(),
            ValueViolation::UndefinedRow,
        );
    }
}
