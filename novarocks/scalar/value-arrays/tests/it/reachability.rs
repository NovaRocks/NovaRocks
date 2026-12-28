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

use arrow_array::{
    Array, ArrayRef, DictionaryArray, Int32Array, LargeListArray, ListArray, MapArray, NullArray,
    StringArray, StructArray, UnionArray, types::Int32Type,
};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Fields, UnionFields};
use novarocks_scalar_types::{
    TypedValueBinding, ValueLayout, ValueLogicalType, ValueTypeRef, ValueTypeStorageLifetime,
};
use novarocks_value_arrays::{
    ValueError, ValueFailure, ValueViolation,
    hydrate::{
        HydrateOptions, HydrateProjection, required_values_satisfied_observed,
        validate_required_rows_in_proven_carrier_observed, validate_required_with_options_observed,
    },
    visit_reachable_child_rows_observed,
};
use std::{convert::Infallible, ops::Range, sync::Arc};

fn visits(source: &ArrayRef, rows: impl IntoIterator<Item = usize>) -> Vec<(usize, Range<usize>)> {
    let mut out = Vec::new();
    visit_reachable_child_rows_observed(
        source,
        rows,
        &mut |_| Ok::<_, Infallible>(()),
        &mut |ordinal, rows| {
            out.push((ordinal, rows));
            Ok(())
        },
    )
    .unwrap();
    out
}

#[test]
fn null_struct_parents_hide_children_and_selected_rows_keep_occurrences() {
    let fields: Fields = vec![
        Arc::new(Field::new("a", DataType::Int32, true)),
        Arc::new(Field::new("b", DataType::Int32, true)),
    ]
    .into();
    let source: ArrayRef = Arc::new(
        StructArray::try_new(
            fields,
            vec![
                Arc::new(Int32Array::from(vec![None, Some(5), Some(8)])),
                Arc::new(Int32Array::from(vec![None, Some(6), Some(9)])),
            ],
            Some(NullBuffer::from(vec![false, true, true])),
        )
        .unwrap(),
    );
    // The first parent is NULL; each field of parent 2 is visited twice.
    assert_eq!(
        visits(&source, [0, 2, 2]),
        vec![(0, 2..3), (1, 2..3), (0, 2..3), (1, 2..3)]
    );
}

#[test]
fn sliced_lists_use_child_offsets_and_skip_null_parent_ranges() {
    for large in [false, true] {
        let values: ArrayRef = Arc::new(Int32Array::from(vec![0, 1, 2, 3, 4, 5, 6, 7]));
        let field = Arc::new(Field::new("item", DataType::Int32, true));
        let validity = Some(NullBuffer::from(vec![true, true, false, true]));
        let source: ArrayRef = if large {
            Arc::new(
                LargeListArray::try_new(
                    field,
                    OffsetBuffer::new(ScalarBuffer::from(vec![1i64, 3, 4, 6, 7])),
                    values,
                    validity,
                )
                .unwrap(),
            )
        } else {
            Arc::new(
                ListArray::try_new(
                    field,
                    OffsetBuffer::new(ScalarBuffer::from(vec![1i32, 3, 4, 6, 7])),
                    values,
                    validity,
                )
                .unwrap(),
            )
        };
        let source = source.slice(1, 3);
        // Local parent 0 references value 3, parent 1 is NULL, parent 2 value 6.
        assert_eq!(visits(&source, 0..3), vec![(0, 3..4), (0, 6..7)]);
    }
}

#[test]
fn sliced_maps_report_key_and_value_coordinates_without_an_entries_wrapper() {
    let fields: Fields = vec![
        Arc::new(Field::new("key", DataType::Int32, false)),
        Arc::new(Field::new("value", DataType::Int32, true)),
    ]
    .into();
    let entries = StructArray::try_new(
        fields.clone(),
        vec![
            Arc::new(Int32Array::from(vec![0, 1, 2, 3, 4, 5])),
            Arc::new(Int32Array::from(vec![10, 11, 12, 13, 14, 15])),
        ],
        None,
    )
    .unwrap();
    let source: ArrayRef = Arc::new(
        MapArray::try_new(
            Arc::new(Field::new("entries", DataType::Struct(fields), false)),
            OffsetBuffer::new(ScalarBuffer::from(vec![1i32, 2, 4, 5])),
            entries,
            Some(NullBuffer::from(vec![true, false, true])),
            false,
        )
        .unwrap(),
    );
    let source = source.slice(1, 2);
    // Local parent 0 is NULL, local parent 1 references entry 4 in both arrays.
    assert_eq!(visits(&source, 0..2), vec![(0, 4..5), (1, 4..5)]);
}

#[test]
fn nested_parent_validity_composes_without_reconstructing_child_geometry() {
    let values: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5]));
    let list: ArrayRef = Arc::new(
        ListArray::try_new(
            Arc::new(Field::new("item", DataType::Int32, true)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 2, 4, 5])),
            values,
            Some(NullBuffer::from(vec![false, true, true])),
        )
        .unwrap(),
    );
    let source: ArrayRef = Arc::new(
        StructArray::try_new(
            vec![Arc::new(Field::new(
                "items",
                list.data_type().clone(),
                true,
            ))]
            .into(),
            vec![Arc::clone(&list)],
            Some(NullBuffer::from(vec![true, false, true])),
        )
        .unwrap(),
    );
    let list_rows = visits(&source, 0..3).into_iter().flat_map(|(_, rows)| rows);
    // Struct parent 1 is NULL, list parent 0 is NULL, so only value 4 survives.
    assert_eq!(visits(&list, list_rows), vec![(0, 4..5)]);
}

#[test]
fn an_empty_parent_selection_does_no_work_and_reports_no_children() {
    let source: ArrayRef = Arc::new(Int32Array::from(vec![1, 2]));
    visit_reachable_child_rows_observed(
        &source,
        [],
        &mut |_| panic!("empty selection must not observe work"),
        &mut |_, _| -> Result<(), Infallible> { panic!("empty selection must not visit a child") },
    )
    .unwrap();
}

#[test]
fn caller_work_and_visitor_failures_keep_the_original_failure() {
    let source: ArrayRef = Arc::new(
        StructArray::try_new(
            vec![Arc::new(Field::new("a", DataType::Int32, false))].into(),
            vec![Arc::new(Int32Array::from(vec![1]))],
            None,
        )
        .unwrap(),
    );
    let work_failure = visit_reachable_child_rows_observed(
        &source,
        [0],
        &mut |_| Err("work stopped"),
        &mut |_, _| panic!("work refused before the visitor"),
    );
    assert!(matches!(
        work_failure,
        Err(ValueFailure::Caller("work stopped"))
    ));
    let visitor_failure =
        visit_reachable_child_rows_observed(&source, [0], &mut |_| Ok(()), &mut |_, _| {
            Err("visitor stopped")
        });
    assert!(matches!(
        visitor_failure,
        Err(ValueFailure::Caller("visitor stopped"))
    ));
}

fn declared(target: &DataType, nullable: bool) -> TypedValueBinding {
    let storage = ValueTypeStorageLifetime::pure();
    TypedValueBinding::try_new(
        ValueTypeRef::try_from_declared_arrow(
            target,
            nullable,
            ValueLogicalType::Physical,
            storage.clone(),
        )
        .unwrap(),
        ValueLayout::try_new(target, storage).unwrap(),
    )
    .unwrap()
}

/// Whether the required values of these rows are present, from the whole-array
/// entries when every row is asked for and from the selected-row entry always.
fn present(source: &ArrayRef, target: &DataType, nullable: bool, rows: &[usize]) -> bool {
    let binding = declared(target, nullable);
    let is_missing = |failure: &ValueFailure<Infallible>| {
        matches!(
            failure,
            ValueFailure::Value(ValueError::Invariant(ValueViolation::RequiredNull))
        )
    };
    let selected = validate_required_rows_in_proven_carrier_observed(
        source,
        &binding,
        rows.iter().copied(),
        &mut |_| Ok::<_, Infallible>(()),
    );
    if let Err(failure) = &selected {
        assert!(is_missing(failure));
    }
    if rows.iter().copied().eq(0..source.len()) {
        let options = HydrateOptions {
            dictionary_value_layout: None,
            projection: HydrateProjection::FrozenNamesAndNullability,
        };
        let whole = validate_required_with_options_observed(
            source,
            &binding,
            options,
            &mut |_| Ok::<_, Infallible>(()),
            &mut |_| Ok(()),
        );
        if let Err(failure) = &whole {
            assert!(is_missing(failure));
        }
        assert_eq!(whole.is_ok(), selected.is_ok());
        assert_eq!(
            required_values_satisfied_observed(
                source,
                &binding,
                options,
                &mut |_| Ok::<_, Infallible>(()),
                &mut |_| Ok(()),
            )
            .unwrap(),
            selected.is_ok()
        );
    }
    selected.is_ok()
}

fn item_struct(nullable: bool) -> DataType {
    DataType::Struct(vec![Field::new("item", DataType::Int32, nullable)].into())
}

#[test]
fn required_values_follow_slices_selection_and_null_parents() {
    let numbers: ArrayRef = Arc::new(Int32Array::from(vec![None, Some(1), Some(2), None]));
    assert!(present(&numbers, &DataType::Int32, true, &[0, 1, 2, 3]));
    assert!(!present(&numbers, &DataType::Int32, false, &[0, 1, 2, 3]));
    assert!(present(&numbers, &DataType::Int32, false, &[1, 2, 1]));
    assert!(present(&numbers, &DataType::Int32, false, &[]));
    assert!(present(
        &numbers.slice(1, 2),
        &DataType::Int32,
        false,
        &[0, 1]
    ));
    assert!(present(&numbers.slice(4, 0), &DataType::Int32, false, &[]));

    // Row 0 is a NULL struct over a missing child. Row 3 is a present struct
    // over one, so only it breaks the declaration of the child.
    let parent: ArrayRef = Arc::new(
        StructArray::try_new(
            vec![Field::new("item", DataType::Int32, true)].into(),
            vec![Arc::clone(&numbers)],
            Some(NullBuffer::from(vec![false, true, true, true])),
        )
        .unwrap(),
    );
    assert!(present(&parent, &item_struct(true), true, &[0, 1, 2, 3]));
    assert!(!present(&parent, &item_struct(false), true, &[0, 1, 2, 3]));
    assert!(present(&parent, &item_struct(false), true, &[0, 1, 2]));
    assert!(present(
        &parent.slice(0, 3),
        &item_struct(false),
        true,
        &[0, 1, 2]
    ));
    assert!(!present(
        &parent.slice(0, 3),
        &item_struct(false),
        false,
        &[0, 1, 2]
    ));
    assert!(!present(
        &parent.slice(3, 1),
        &item_struct(false),
        true,
        &[0]
    ));
}

#[test]
fn required_list_items_and_map_entries_are_read_through_visible_offsets() {
    // Item 0 lies before the first offset and item 3 below a NULL list.
    let items: ArrayRef = Arc::new(Int32Array::from(vec![
        None,
        Some(1),
        Some(2),
        None,
        Some(4),
        None,
    ]));
    let list: ArrayRef = Arc::new(
        ListArray::try_new(
            Arc::new(Field::new("item", DataType::Int32, true)),
            OffsetBuffer::new(ScalarBuffer::from(vec![1, 3, 4, 5, 6])),
            items,
            Some(NullBuffer::from(vec![true, false, true, true])),
        )
        .unwrap(),
    );
    let target = |nullable| DataType::List(Arc::new(Field::new("item", DataType::Int32, nullable)));
    assert!(present(&list, &target(true), true, &[0, 1, 2, 3]));
    assert!(!present(&list, &target(false), true, &[0, 1, 2, 3]));
    assert!(present(&list.slice(0, 3), &target(false), true, &[0, 1, 2]));
    assert!(present(&list, &target(false), true, &[2, 0, 1]));

    let map_type = |nullable| {
        DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        Field::new("key", DataType::Int32, false),
                        Field::new("value", DataType::Int32, nullable),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        )
    };
    let DataType::Map(entries_field, _) = map_type(true) else {
        unreachable!()
    };
    let DataType::Struct(fields) = entries_field.data_type().clone() else {
        unreachable!()
    };
    let map: ArrayRef = Arc::new(
        MapArray::try_new(
            entries_field,
            OffsetBuffer::new(ScalarBuffer::from(vec![0, 1, 2])),
            StructArray::try_new(
                fields,
                vec![
                    Arc::new(Int32Array::from(vec![10, 11])),
                    Arc::new(Int32Array::from(vec![Some(1), None])),
                ],
                None,
            )
            .unwrap(),
            None,
            false,
        )
        .unwrap(),
    );
    assert!(present(&map, &map_type(true), true, &[0, 1]));
    assert!(!present(&map, &map_type(false), true, &[0, 1]));
    assert!(present(&map, &map_type(false), true, &[0]));
}

#[test]
fn only_referenced_dictionary_nulls_are_missing_values() {
    let dictionary = |keys: Vec<Option<i32>>, values: Vec<Option<&str>>| -> ArrayRef {
        Arc::new(
            DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(keys),
                Arc::new(StringArray::from(values)),
            )
            .unwrap(),
        )
    };
    let unused = dictionary(vec![Some(1), Some(1)], vec![None, Some("kept")]);
    assert!(present(&unused, &DataType::Utf8, false, &[0, 1]));
    let used = dictionary(vec![Some(1), Some(0)], vec![None, Some("kept")]);
    assert!(!present(&used, &DataType::Utf8, false, &[0, 1]));
    assert!(present(&used, &DataType::Utf8, false, &[0]));
    assert!(present(&used, &DataType::Utf8, true, &[0, 1]));
    // No key addresses an empty dictionary when every key is NULL.
    let empty = dictionary(vec![None, None], vec![]);
    assert!(present(&empty, &DataType::Utf8, true, &[0, 1]));
    assert!(!present(&empty, &DataType::Utf8, false, &[0, 1]));
}

#[test]
fn null_and_union_carriers_answer_with_logical_nulls_at_any_depth() {
    let nulls: ArrayRef = Arc::new(NullArray::new(2));
    assert!(present(&nulls, &DataType::Null, true, &[0, 1]));
    assert!(!present(&nulls, &DataType::Null, false, &[0, 1]));
    assert!(present(&nulls.slice(0, 0), &DataType::Null, false, &[]));

    let fields = |nullable| {
        UnionFields::try_new(
            [2, 5],
            ["a", "b"].map(|name| Field::new(name, DataType::Int32, nullable)),
        )
        .unwrap()
    };
    // Logical values: 7, 8, NULL.
    let union: ArrayRef = Arc::new(
        UnionArray::try_new(
            fields(true),
            vec![2, 5, 2].into(),
            Some(vec![0, 0, 1].into()),
            vec![
                Arc::new(Int32Array::from(vec![Some(7), None])),
                Arc::new(Int32Array::from(vec![8])),
            ],
        )
        .unwrap(),
    );
    let union_type = |nullable| DataType::Union(fields(nullable), arrow_schema::UnionMode::Dense);
    assert!(present(&union, &union_type(true), true, &[0, 1, 2]));
    for (nullable, branch) in [(false, true), (true, false)] {
        assert!(!present(&union, &union_type(branch), nullable, &[0, 1, 2]));
        assert!(present(&union, &union_type(branch), nullable, &[1, 0]));
    }

    let nested = |field: Field, child: &ArrayRef| -> ArrayRef {
        Arc::new(
            StructArray::try_new(
                vec![field].into(),
                vec![Arc::clone(child)],
                Some(NullBuffer::from(vec![true, true, false])),
            )
            .unwrap(),
        )
    };
    let holder = |nullable| Field::new("held", union_type(true), nullable);
    let hidden = nested(holder(true), &union);
    let target = DataType::Struct(vec![holder(false)].into());
    assert!(present(&hidden, &target, true, &[0, 1, 2]));
    let shown: ArrayRef =
        Arc::new(StructArray::try_new(vec![holder(true)].into(), vec![union], None).unwrap());
    assert!(!present(&shown, &target, true, &[0, 1, 2]));
    assert!(present(&shown, &target, true, &[0, 1]));
}
