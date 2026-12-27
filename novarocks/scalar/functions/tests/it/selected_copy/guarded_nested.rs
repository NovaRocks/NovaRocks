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

use arrow_array::{
    Array, ArrayRef, BooleanArray, Int64Array, ListArray, MapArray, NullArray, StringArray,
    StructArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field};
use novarocks_functions::control_values::{AssemblyPlan, assemble_values, supports_indexed_result};
use novarocks_functions::selected_copy::{
    CopyError, guarded_result_extent, preflight_guarded_interleave, supports_guarded_result,
};
use novarocks_functions::{KernelDiagnostic, KernelEvaluationControl, KernelFailure};
use std::sync::Arc;

struct Control;
impl KernelEvaluationControl for Control {
    fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
        panic!("interleave must not wait")
    }
}

#[test]
fn indexed_array_of_unknown_keeps_empty_array_null_array_and_null_element_distinct() {
    let item = Arc::new(Field::new("item", DataType::Null, true));
    let source: ArrayRef = Arc::new(ListArray::new(
        item,
        OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 0, 1])),
        Arc::new(NullArray::new(1)),
        None,
    ));
    let output = assemble_values(
        AssemblyPlan::Indexed {
            result_type: source.data_type(),
            sources: &[Some(&source)],
            choices: &[Some((0, 0)), None, Some((0, 1))],
        },
        &Control,
    )
    .unwrap();

    assert_eq!(output.data_type(), source.data_type());
    let output = output.as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(output.value_offsets(), &[0, 0, 0, 1]);
    assert!(output.is_valid(0));
    assert!(output.is_null(1));
    assert!(output.is_valid(2));
    assert_eq!(output.values().data_type(), &DataType::Null);
    assert_eq!(output.values().logical_null_count(), 1);
}

#[test]
fn indexed_struct_of_unknown_keeps_parent_validity_separate_from_the_field() {
    let fields = vec![Arc::new(Field::new("unknown", DataType::Null, true))].into();
    let source: ArrayRef = Arc::new(StructArray::new(
        fields,
        vec![Arc::new(NullArray::new(1))],
        None,
    ));
    let output = assemble_values(
        AssemblyPlan::Indexed {
            result_type: source.data_type(),
            sources: &[Some(&source)],
            choices: &[None, Some((0, 0))],
        },
        &Control,
    )
    .unwrap();

    assert_eq!(output.data_type(), source.data_type());
    let output = output.as_any().downcast_ref::<StructArray>().unwrap();
    assert!(output.is_null(0));
    assert!(output.is_valid(1));
    assert_eq!(output.column(0).logical_null_count(), 2);
}

fn list_struct_sources() -> Vec<ArrayRef> {
    let fields: arrow_schema::Fields = vec![
        Arc::new(Field::new("user_field", DataType::Utf8, true)),
        Arc::new(Field::new("number", DataType::Int64, true)),
    ]
    .into();
    let first_child: ArrayRef = Arc::new(StructArray::new(
        fields.clone(),
        vec![
            Arc::new(StringArray::from(vec![
                "outside",
                "NULL-first",
                "NULL-second",
                "tail",
            ])),
            Arc::new(Int64Array::from(vec![10, 20, 30, 40])),
        ],
        Some(NullBuffer::from(vec![true, true, false, true])),
    ));
    let field = Arc::new(Field::new("item", first_child.data_type().clone(), true));
    let first: ArrayRef = Arc::new(ListArray::new(
        field.clone(),
        OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1, 3, 4])),
        first_child,
        Some(NullBuffer::from(vec![true, false, true])),
    ));
    let second_child: ArrayRef = Arc::new(StructArray::new(
        fields,
        vec![
            Arc::new(StringArray::from(vec!["other"])),
            Arc::new(Int64Array::from(vec![99])),
        ],
        None,
    ));
    vec![
        first.slice(1, 2),
        Arc::new(ListArray::new(
            field,
            OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1])),
            second_child,
            None,
        )),
    ]
}

#[test]
fn nested_interleave_list_struct_keeps_sliced_offsets_null_parent_spans_and_raw_struct_children() {
    let sources = list_struct_sources();
    let ty = sources[0].data_type();
    let choices = [(0, 1), (1, 0), (0, 0), (0, 1)];
    assert!(supports_guarded_result(ty));
    preflight_guarded_interleave(ty, &sources, &choices, |_| Ok(())).unwrap();
    let borrowed: Vec<&dyn Array> = sources.iter().map(AsRef::as_ref).collect();
    let output = arrow_select::interleave::interleave(&borrowed, &choices).unwrap();
    assert_eq!(output.data_type(), ty);
    let output = output.as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(output.value_offsets(), &[0, 1, 2, 4, 5]);
    assert_eq!(
        (0..4).map(|row| output.is_valid(row)).collect::<Vec<_>>(),
        vec![true, true, false, true]
    );
    let child = output
        .values()
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    assert_eq!(
        (0..5).map(|row| child.is_valid(row)).collect::<Vec<_>>(),
        vec![true, true, true, false, true]
    );
    let strings = child
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(
        (0..5).map(|row| strings.value(row)).collect::<Vec<_>>(),
        vec!["tail", "other", "NULL-first", "NULL-second", "tail"]
    );
    assert_eq!(
        child
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .as_ref(),
        &[40, 99, 20, 30, 40]
    );
}

fn struct_list_sources() -> Vec<ArrayRef> {
    let field = Arc::new(Field::new("item", DataType::Utf8, true));
    let first_list: ArrayRef = Arc::new(ListArray::new(
        field.clone(),
        OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 2, 3])),
        Arc::new(StringArray::from(vec!["a", "b", "NULL-payload"])),
        None,
    ));
    let second_list: ArrayRef = Arc::new(ListArray::new(
        field,
        OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1, 2])),
        Arc::new(StringArray::from(vec!["unused", "c"])),
        None,
    ));
    let fields: arrow_schema::Fields = vec![
        Arc::new(Field::new(
            "nested_user_list",
            first_list.data_type().clone(),
            true,
        )),
        Arc::new(Field::new("flag", DataType::Boolean, true)),
    ]
    .into();
    vec![
        Arc::new(StructArray::new(
            fields.clone(),
            vec![first_list, Arc::new(BooleanArray::from(vec![true, false]))],
            Some(NullBuffer::from(vec![true, false])),
        )),
        Arc::new(StructArray::new(
            fields,
            vec![second_list, Arc::new(BooleanArray::from(vec![false, true]))],
            None,
        )),
    ]
}

#[test]
fn indexed_struct_list_assembly_keeps_typed_null_sentinel_and_raw_null_parent_fields() {
    let sources = struct_list_sources();
    let slots = [Some(&sources[0]), Some(&sources[1])];
    let output = assemble_values(
        AssemblyPlan::Indexed {
            result_type: sources[0].data_type(),
            sources: &slots,
            choices: &[Some((0, 0)), None, Some((1, 1)), Some((0, 1))],
        },
        &Control,
    )
    .unwrap();
    let output = output.as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(
        (0..4).map(|row| output.is_valid(row)).collect::<Vec<_>>(),
        vec![true, false, true, false]
    );
    assert_eq!(output.fields()[0].name(), "nested_user_list");
    let lists = output
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    assert_eq!(lists.value_offsets(), &[0, 2, 2, 3, 4]);
    assert_eq!(
        (0..4).map(|row| lists.is_valid(row)).collect::<Vec<_>>(),
        vec![true, false, true, true]
    );
    let strings = lists
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(
        strings.iter().collect::<Vec<_>>(),
        vec![Some("a"), Some("b"), Some("c"), Some("NULL-payload")]
    );
    assert_eq!(
        output
            .column(1)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some(true), None, Some(true), Some(false)]
    );
}

fn map_list_sources() -> Vec<ArrayRef> {
    let item = Arc::new(Field::new("item", DataType::Int64, true));
    let fields: arrow_schema::Fields = vec![
        Arc::new(Field::new("key", DataType::Utf8, false)),
        Arc::new(Field::new("value", DataType::List(item.clone()), true)),
    ]
    .into();
    let entries_field = Arc::new(
        Field::new("entries", DataType::Struct(fields.clone()), false)
            .with_metadata([("test.map".to_owned(), "exact".to_owned())]),
    );
    let map = |keys: StringArray, values: ListArray, offsets: Vec<i32>, nulls| {
        MapArray::new(
            entries_field.clone(),
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            StructArray::new(fields.clone(), vec![Arc::new(keys), Arc::new(values)], None),
            nulls,
            true,
        )
    };
    let left = map(
        StringArray::from(vec!["outside", "hidden-a", "hidden-b", "tail", "skipped"]),
        ListArray::new(
            item.clone(),
            OffsetBuffer::new(vec![0i32, 1, 2, 4, 4, 5].into()),
            Arc::new(Int64Array::from(vec![666, 11, 21, 22, 999])),
            Some(NullBuffer::from(vec![true, false, true, true, true])),
        ),
        vec![0, 1, 3, 4, 5],
        Some(NullBuffer::from(vec![true, false, true, true])),
    );
    let right = map(
        StringArray::from(vec!["right"]),
        ListArray::new(
            item,
            OffsetBuffer::new(vec![0i32, 1].into()),
            Arc::new(Int64Array::from(vec![77])),
            None,
        ),
        vec![0, 1],
        None,
    );
    vec![Arc::new(left.slice(1, 3)), Arc::new(right)]
}

#[test]
fn nested_indexed_map_interleaves_exact_entries_from_selected_physical_ranges() {
    let sources = map_list_sources();
    let ty = sources[0].data_type();
    assert!(supports_guarded_result(ty));
    let output = assemble_values(
        AssemblyPlan::Indexed {
            result_type: ty,
            sources: &[Some(&sources[0]), Some(&sources[1])],
            choices: &[Some((0, 1)), None, Some((1, 0)), Some((0, 0)), Some((0, 1))],
        },
        &Control,
    )
    .unwrap();
    assert_eq!(output.data_type(), ty);
    let output = output.as_any().downcast_ref::<MapArray>().unwrap();
    assert_eq!(output.value_offsets(), &[0, 1, 1, 2, 4, 5]);
    assert_eq!(
        output.nulls(),
        Some(&NullBuffer::from(vec![true, false, true, false, true]))
    );
    assert_eq!(output.entries().null_count(), 0);
    let keys = output
        .keys()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(
        keys.iter().collect::<Vec<_>>(),
        vec![
            Some("tail"),
            Some("right"),
            Some("hidden-a"),
            Some("hidden-b"),
            Some("tail")
        ]
    );
    let values = output
        .values()
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    assert_eq!(values.value_offsets(), &[0, 0, 1, 2, 4, 4]);
    assert!(values.is_null(2));
    assert_eq!(
        values
            .values()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .as_ref(),
        &[77, 11, 21, 22]
    );

    let empty = assemble_values(
        AssemblyPlan::Indexed {
            result_type: ty,
            sources: &[Some(&sources[0]), Some(&sources[1])],
            choices: &[],
        },
        &Control,
    )
    .unwrap();
    assert_eq!(empty.data_type(), ty);
    let empty = empty.as_any().downcast_ref::<MapArray>().unwrap();
    assert_eq!(empty.value_offsets(), &[0]);
    assert!(empty.entries().is_empty());
}

#[test]
fn nested_map_preflight_rejects_i32_child_offset_overflow() {
    let count = i32::MAX / 2 + 1;
    let keys = StructArray::new_empty_fields(count as usize, None);
    let fields: arrow_schema::Fields = vec![
        Arc::new(Field::new("key", keys.data_type().clone(), false)),
        Arc::new(Field::new("value", DataType::Null, true)),
    ]
    .into();
    let entries = StructArray::new(
        fields.clone(),
        vec![Arc::new(keys), Arc::new(NullArray::new(count as usize))],
        None,
    );
    // Zero-buffer entries make the i32 boundary test independent of memory.
    let source: ArrayRef = Arc::new(MapArray::new(
        Arc::new(Field::new("entries", DataType::Struct(fields), false)),
        OffsetBuffer::new(vec![0i32, count].into()),
        entries,
        None,
        false,
    ));
    assert!(matches!(
        preflight_guarded_interleave(
            source.data_type(),
            std::slice::from_ref(&source),
            &[(0, 0), (0, 0)],
            |_| Ok(())
        ),
        Err(CopyError::Extent(_))
    ));
}

#[test]
fn nested_indexed_empty_output_keeps_complete_type_and_real_empty_child_offsets() {
    let sources = list_struct_sources();
    let output = assemble_values(
        AssemblyPlan::Indexed {
            result_type: sources[0].data_type(),
            sources: &[Some(&sources[0])],
            choices: &[],
        },
        &Control,
    )
    .unwrap();
    assert_eq!(output.data_type(), sources[0].data_type());
    let list = output.as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(list.value_offsets(), &[0]);
    let child = list
        .values()
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    assert_eq!(child.len(), 0);
    assert_eq!(
        child
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value_offsets(),
        &[0]
    );
}

#[test]
fn nested_interleave_rejects_exact_type_source_choice_and_static_extent_failures() {
    let sources = list_struct_sources();
    for choices in [&[(2, 0)][..], &[(0, 2)][..], &[(0, usize::MAX)][..]] {
        assert!(matches!(
            preflight_guarded_interleave(sources[0].data_type(), &sources, choices, |_| Ok(())),
            Err(CopyError::Invalid(_))
        ));
    }
    let renamed = DataType::List(Arc::new(Field::new(
        "wrong_list_name",
        if let DataType::List(field) = sources[0].data_type() {
            field.data_type().clone()
        } else {
            unreachable!()
        },
        true,
    )));
    assert!(matches!(
        preflight_guarded_interleave(&renamed, &sources, &[(0, 0)], |_| Ok(())),
        Err(CopyError::Invalid(_))
    ));
    assert!(matches!(
        guarded_result_extent(sources[0].data_type(), usize::MAX),
        Err(CopyError::Extent(_))
    ));
    let struct_type =
        DataType::Struct(vec![Arc::new(Field::new("wide", DataType::Int64, true))].into());
    assert!(matches!(
        guarded_result_extent(&struct_type, isize::MAX as usize / 8 + 1),
        Err(CopyError::Extent(_))
    ));
}

#[test]
fn nested_guarded_carriers_do_not_admit_other_encoding_or_child_protocols() {
    let map = |entries_nullable, key_nullable, value_type| {
        DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        Arc::new(Field::new("key", DataType::Utf8, key_nullable)),
                        Arc::new(Field::new("value", value_type, true)),
                    ]
                    .into(),
                ),
                entries_nullable,
            )),
            false,
        )
    };
    for ty in [
        DataType::FixedSizeBinary(0),
        DataType::FixedSizeBinary(-1),
        DataType::Union(
            arrow_schema::UnionFields::empty(),
            arrow_schema::UnionMode::Sparse,
        ),
        DataType::Struct(
            vec![Arc::new(Field::new(
                "encoded",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
                true,
            ))]
            .into(),
        ),
        map(true, false, DataType::Int64),
        map(false, true, DataType::Int64),
    ] {
        assert!(!supports_indexed_result(&ty));
        assert!(matches!(
            guarded_result_extent(&ty, 1),
            Err(CopyError::Unsupported(_))
        ));
        assert!(
            assemble_values(
                AssemblyPlan::Indexed {
                    result_type: &ty,
                    sources: &[],
                    choices: &[None]
                },
                &Control
            )
            .is_err()
        );
    }
}

#[test]
fn every_nested_interleave_callback_refusal_preserves_primary_cause_without_tail() {
    assert_callback_refusals(&list_struct_sources());
    assert_callback_refusals(&map_list_sources());
}

fn assert_callback_refusals(sources: &[ArrayRef]) {
    let choices = [(0, 1), (1, 0), (0, 0), (0, 1)];
    let mut calls = 0;
    preflight_guarded_interleave(sources[0].data_type(), sources, &choices, |_| {
        calls += 1;
        Ok(())
    })
    .unwrap();
    assert!(
        calls > 30,
        "the actual nested source/offset/child walk must be observed"
    );
    for cause in [
        KernelFailure::Cancelled,
        KernelFailure::DeadlineExceeded,
        KernelFailure::ResourceExhausted,
        KernelFailure::InvalidProgram(KernelDiagnostic::new("original invalid")),
        KernelFailure::Internal(KernelDiagnostic::new("original internal")),
        KernelFailure::Operational(KernelDiagnostic::new("original operation")),
        KernelFailure::InstanceFailed,
    ] {
        for fail_at in 1..=calls {
            let mut seen = 0;
            let result =
                preflight_guarded_interleave(sources[0].data_type(), sources, &choices, |_| {
                    seen += 1;
                    if seen == fail_at {
                        Err(cause.clone())
                    } else {
                        Ok(())
                    }
                });
            assert!(
                matches!(result, Err(CopyError::Control(ref actual)) if *actual == cause),
                "cause={cause:?}, callback={fail_at}, result={result:?}"
            );
            assert_eq!(
                seen, fail_at,
                "a refusal must not trigger a footer or another nested callback"
            );
        }
    }
}

#[test]
fn legacy_nested_fill_nulls_keeps_its_original_arrow_zip_path() {
    let field = Arc::new(Field::new("item", DataType::Utf8, true));
    let left: ArrayRef = Arc::new(ListArray::new(
        field.clone(),
        OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1, 1, 2])),
        Arc::new(StringArray::from(vec!["a", "b"])),
        Some(NullBuffer::from(vec![true, false, true])),
    ));
    let right: ArrayRef = Arc::new(ListArray::new(
        field,
        OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1, 3, 4])),
        Arc::new(StringArray::from(vec!["unused", "y", "z", "also-unused"])),
        None,
    ));
    let output = assemble_values(
        AssemblyPlan::FillNulls {
            left: &left,
            right: &right,
        },
        &Control,
    )
    .unwrap();
    let list = output.as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(list.value_offsets(), &[0, 1, 3, 4]);
    assert_eq!(list.null_count(), 0);
    assert_eq!(
        list.values()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some("a"), Some("y"), Some("z"), Some("b")]
    );
}

#[test]
fn guarded_fixed_binary_roots_keep_selected_bytes_nulls_metadata_and_extent() {
    use arrow_array::FixedSizeBinaryArray;
    let first = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
        [Some([1u8; 16]), None, Some([3u8; 16])].into_iter(),
        16,
    )
    .unwrap();
    let first: ArrayRef = Arc::new(first.slice(1, 2));
    let second: ArrayRef =
        Arc::new(FixedSizeBinaryArray::try_from_iter([[9u8; 16]].into_iter()).unwrap());
    let ty = DataType::FixedSizeBinary(16);
    let choices = [Some((1, 0)), Some((0, 0)), None, Some((0, 1)), Some((1, 0))];
    assert!(supports_guarded_result(&ty));
    assert!(supports_indexed_result(&ty));
    let output = assemble_values(
        AssemblyPlan::Indexed {
            result_type: &ty,
            sources: &[Some(&first), Some(&second)],
            choices: &choices,
        },
        &Control,
    )
    .unwrap();
    assert_eq!(output.data_type(), &ty);
    let fixed = output
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .unwrap();
    assert_eq!(fixed.value_length(), 16);
    assert_eq!(fixed.len(), 5);
    assert_eq!(fixed.value(0), &[9u8; 16]);
    assert!(fixed.is_null(1), "selected source NULL remains NULL");
    assert!(fixed.is_null(2), "typed NULL sentinel remains NULL");
    assert_eq!(fixed.value(3), &[3u8; 16]);
    assert_eq!(fixed.value(4), &[9u8; 16]);
    let empty = assemble_values(
        AssemblyPlan::Indexed {
            result_type: &ty,
            sources: &[Some(&first), Some(&second)],
            choices: &[],
        },
        &Control,
    )
    .unwrap();
    assert_eq!(empty.data_type(), &ty);
    assert_eq!(empty.len(), 0);

    let list_field = Arc::new(Field::new("item", ty.clone(), true));
    let first_list: ArrayRef = Arc::new(ListArray::new(
        list_field.clone(),
        arrow_buffer::OffsetBuffer::new(vec![0i32, 2, 2].into()),
        first.clone(),
        Some(NullBuffer::from(vec![true, false])),
    ));
    let second_list: ArrayRef = Arc::new(ListArray::new(
        list_field.clone(),
        arrow_buffer::OffsetBuffer::new(vec![0i32, 1].into()),
        second.clone(),
        None,
    ));
    let list_ty = DataType::List(list_field);
    let listed = assemble_values(
        AssemblyPlan::Indexed {
            result_type: &list_ty,
            sources: &[Some(&first_list), Some(&second_list)],
            choices: &choices,
        },
        &Control,
    )
    .unwrap();
    assert_eq!(listed.data_type(), &list_ty);
    let listed = listed.as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(listed.value_offsets(), &[0, 1, 3, 3, 3, 4]);
    assert_eq!(
        (0..5).map(|row| listed.is_valid(row)).collect::<Vec<_>>(),
        vec![true, true, false, false, true]
    );
    let child = listed
        .values()
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .unwrap();
    assert_eq!(child.len(), 4);
    assert_eq!(child.value(0), &[9u8; 16]);
    assert!(child.is_null(1));
    assert_eq!(child.value(2), &[3u8; 16]);
    assert_eq!(child.value(3), &[9u8; 16]);

    let fields: arrow_schema::Fields = vec![Arc::new(
        Field::new("exact_fixed_child", ty.clone(), true).with_metadata(
            std::collections::HashMap::from([("fixed.fixture.tag".into(), "unchanged".into())]),
        ),
    )]
    .into();
    let first_struct: ArrayRef = Arc::new(StructArray::new(
        fields.clone(),
        vec![first],
        Some(NullBuffer::from(vec![true, false])),
    ));
    let second_struct: ArrayRef = Arc::new(StructArray::new(fields.clone(), vec![second], None));
    let struct_ty = DataType::Struct(fields);
    assert!(supports_guarded_result(&struct_ty));
    let output = assemble_values(
        AssemblyPlan::Indexed {
            result_type: &struct_ty,
            sources: &[Some(&first_struct), Some(&second_struct)],
            choices: &choices,
        },
        &Control,
    )
    .unwrap();
    assert_eq!(output.data_type(), &struct_ty);
    let output = output.as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(
        (0..5).map(|row| output.is_valid(row)).collect::<Vec<_>>(),
        vec![true, true, false, false, true],
    );
    assert_eq!(output.fields()[0].name(), "exact_fixed_child");
    assert_eq!(
        output.fields()[0].metadata()["fixed.fixture.tag"],
        "unchanged"
    );
    let child = output
        .column(0)
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .unwrap();
    assert_eq!(
        (0..5).map(|row| child.is_valid(row)).collect::<Vec<_>>(),
        vec![true, false, false, true, true],
    );
    assert_eq!(child.value(0), &[9u8; 16]);
    assert_eq!(
        child.value(3),
        &[3u8; 16],
        "NULL parent keeps actual raw fixed child"
    );
    assert_eq!(child.value(4), &[9u8; 16]);

    // Static geometry only: never attempt these enormous allocations.
    // The Fixed child reaches the SAME MutableBuffer author recursively.
    let quantum = 64usize.max(arrow_buffer::alloc::ALIGNMENT);
    let aligned_max = (isize::MAX as usize / quantum) * quantum;
    let largest = aligned_max / 16;
    let largest_unrounded = isize::MAX as usize / 16;
    assert!(largest < largest_unrounded);
    for shape in [&ty, &struct_ty] {
        assert!(guarded_result_extent(shape, largest).is_ok());
        for rows in [largest + 1, largest_unrounded, largest_unrounded + 1] {
            assert!(matches!(
                guarded_result_extent(shape, rows),
                Err(CopyError::Extent(_))
            ));
        }
    }
    assert!(matches!(
        preflight_guarded_interleave(
            &DataType::FixedSizeBinary(8),
            &[output.column(0).clone()],
            &[(0, 0)],
            |_| Ok(())
        ),
        Err(CopyError::Invalid(_))
    ));
}

#[test]
fn indexed_large_list_preserves_selected_order_repeats_and_typed_nulls() {
    let source: ArrayRef = Arc::new(arrow_array::LargeListArray::new(
        Arc::new(Field::new("item", DataType::Int64, true)),
        OffsetBuffer::new(ScalarBuffer::from(vec![0i64, 1, 3])),
        Arc::new(Int64Array::from(vec![Some(1), None, Some(2)])),
        None,
    ));
    let output = assemble_values(
        AssemblyPlan::Indexed {
            result_type: source.data_type(),
            sources: &[Some(&source)],
            choices: &[Some((0, 1)), None, Some((0, 0)), Some((0, 1))],
        },
        &Control,
    )
    .unwrap();
    let list = output
        .as_any()
        .downcast_ref::<arrow_array::LargeListArray>()
        .unwrap();
    assert_eq!(list.value_offsets(), &[0, 2, 2, 3, 5]);
    assert!(list.is_null(1));
    assert_eq!(
        list.values().as_any().downcast_ref::<Int64Array>().unwrap(),
        &Int64Array::from(vec![None, Some(2), Some(1), None, Some(2)])
    );
}
