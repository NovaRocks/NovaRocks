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
//! Check temporary comparator estimates and the observed Arrow factory independently.
use super::*;
use arrow_array::{ArrayRef, BinaryViewArray, Int64Array, ListViewArray, StringViewArray};
use arrow_ord::sort::lexsort_to_indices;
use arrow_schema::{Field, SortOptions};
use novarocks_scalar_types::ValueTypeStorageLifetime;
use std::{cell::Cell, sync::Arc};
#[derive(Debug, Eq, PartialEq)]
struct Refusal(u32);
fn columns(rows: usize, count: usize) -> Vec<SortColumn> {
    (0..count)
        .map(|ordinal| SortColumn {
            values: Arc::new(Int64Array::from(
                (0..rows)
                    .map(|row| i64::try_from(rows - row + ordinal).unwrap())
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            options: None,
        })
        .collect()
}
fn observe(columns: &[SortColumn], limit: Option<usize>) -> (LexsortStructureFacts, usize, usize) {
    let temporary_bytes = Cell::new(0);
    let retained_bytes = Cell::new(0);
    let facts = {
        let mut temporary_request = |layout: Layout| {
            temporary_bytes.set(temporary_bytes.get() + layout.size());
            Ok::<_, Refusal>(())
        };
        let mut retained_request = |layout: Layout| {
            retained_bytes.set(retained_bytes.get() + layout.size());
            Ok::<_, Refusal>(())
        };
        let mut temporary_opaque = |bytes| {
            temporary_bytes.set(temporary_bytes.get() + bytes);
            Ok::<_, Refusal>(())
        };
        let mut retained_opaque = |bytes| {
            retained_bytes.set(retained_bytes.get() + bytes);
            Ok::<_, Refusal>(())
        };
        // Pure model probes record the two genuine observation channels. They
        // claim no BE funding, owner, capacity or physical allocation receipt.
        let mut temporary = ValueSchemaCreation::new(
            ValueTypeStorageLifetime::pure(),
            &mut temporary_request,
            &mut temporary_opaque,
        );
        let mut retained = ValueSchemaCreation::new(
            ValueTypeStorageLifetime::pure(),
            &mut retained_request,
            &mut retained_opaque,
        );
        preflight_lexsort_structure_construction(
            columns,
            limit,
            &mut temporary,
            &mut retained,
            &mut |_| Ok(()),
        )
        .unwrap()
    };
    (facts, temporary_bytes.get(), retained_bytes.get())
}
#[test]
fn lexsort_structures_follow_actual_single_fixed_and_dynamic_branches_without_row_fees() {
    let (single, temporary, retained) = observe(&columns(17, 1), None);
    assert_eq!(single.comparator_nodes, 0);
    assert_eq!(
        temporary, 0,
        "all-valid scalar single-key path builds no comparator or NULL scratch"
    );
    assert!(
        retained > 0,
        "the actual UInt32 output/header including its one Arc is observed"
    );
    let (fixed, fixed_bytes, fixed_output) = observe(&columns(17, 2), Some(3));
    assert_eq!(fixed.comparator_nodes, 2);
    assert_eq!(
        fixed.comparator_vectors, 1,
        "FixedComparator still constructs its original Vec first"
    );
    assert!(fixed_bytes > 0);
    let (wide, wide_bytes, wide_output) = observe(&columns(17, 6), None);
    assert_eq!(wide.comparator_nodes, 6);
    assert_eq!(wide.comparator_vectors, 1);
    assert!(wide_bytes > fixed_bytes);
    let (_, other_rows, other_output) = observe(&columns(257, 6), Some(1));
    assert_eq!(
        wide_bytes, other_rows,
        "row indices/tuple/rank stock does not enter structure-only fees"
    );
    assert_eq!(retained, fixed_output);
    assert_eq!(retained, wide_output);
    assert_eq!(retained, other_output);
}
#[test]
fn lexsort_structure_preflight_preserves_original_arrow_indices() {
    let columns = vec![
        SortColumn {
            values: Arc::new(Int64Array::from(vec![Some(2), Some(1), None, Some(1)])) as ArrayRef,
            options: None,
        },
        SortColumn {
            values: Arc::new(StringArray::from(vec!["a", "z", "n", "a"])) as ArrayRef,
            options: None,
        },
    ];
    let (_, temporary, retained) = observe(&columns, None);
    assert!(temporary > 0 && retained > 0);
    let output = lexsort_to_indices(&columns, None).unwrap();
    assert_eq!(output.values().as_ref(), &[2, 3, 1, 0]);
    let limited = lexsort_to_indices(&columns, Some(2)).unwrap();
    assert_eq!(limited.values().as_ref(), &[2, 3]);
}
#[test]
fn lexsort_structure_first_host_or_work_refusal_is_nominal_without_tail() {
    let columns = columns(9, 2);
    let mut temporary_calls = 0;
    let failure = {
        let mut temporary_request = |_: Layout| Ok::<_, Refusal>(());
        let mut retained_request = |_: Layout| -> Result<(), Refusal> {
            panic!("retained request after temporary refusal")
        };
        let mut temporary_opaque = |_: usize| {
            temporary_calls += 1;
            Err(Refusal(37))
        };
        let mut retained_opaque = |_: usize| -> Result<(), Refusal> {
            panic!("retained callback after temporary refusal")
        };
        let mut temporary = ValueSchemaCreation::new(
            ValueTypeStorageLifetime::pure(),
            &mut temporary_request,
            &mut temporary_opaque,
        );
        let mut retained = ValueSchemaCreation::new(
            ValueTypeStorageLifetime::pure(),
            &mut retained_request,
            &mut retained_opaque,
        );
        preflight_lexsort_structure_construction(
            &columns,
            None,
            &mut temporary,
            &mut retained,
            &mut |_| Ok(()),
        )
        .unwrap_err()
    };
    assert!(matches!(
        failure,
        CopyConstructionError::Creator(Refusal(37))
    ));
    assert_eq!(temporary_calls, 1);
    let mut any_request =
        |_: Layout| -> Result<(), Refusal> { panic!("request after original work refusal") };
    let mut any_opaque = |_: usize| -> Result<(), Refusal> {
        panic!("opaque observation after original work refusal")
    };
    let mut work_calls = 0;
    let mut temporary = ValueSchemaCreation::new(
        ValueTypeStorageLifetime::pure(),
        &mut any_request,
        &mut any_opaque,
    );
    let mut retained_request =
        |_: Layout| -> Result<(), Refusal> { panic!("request after original work refusal") };
    let mut retained_opaque = |_: usize| -> Result<(), Refusal> {
        panic!("opaque observation after original work refusal")
    };
    let mut retained = ValueSchemaCreation::new(
        ValueTypeStorageLifetime::pure(),
        &mut retained_request,
        &mut retained_opaque,
    );
    let failure = preflight_lexsort_structure_construction(
        &columns,
        None,
        &mut temporary,
        &mut retained,
        &mut |_| {
            work_calls += 1;
            Err(Refusal(91))
        },
    )
    .unwrap_err();
    assert!(matches!(
        failure,
        CopyConstructionError::Creator(Refusal(91))
    ));
    assert_eq!(work_calls, 1);
}
#[test]
fn lexsort_model_coverage_failure_keeps_unadmitted_list_view_separate() {
    let list_view = ListViewArray::try_new(
        Arc::new(Field::new("item", DataType::Int64, false)),
        vec![0_i32, 1].into(),
        vec![1_i32, 1].into(),
        Arc::new(Int64Array::from(vec![2, 1])),
        None,
    )
    .unwrap();
    let columns = vec![SortColumn {
        values: Arc::new(list_view),
        options: None,
    }];
    assert_eq!(
        lexsort_to_indices(&columns, None)
            .unwrap()
            .values()
            .as_ref(),
        &[1, 0]
    );
    let mut request =
        |_: Layout| -> Result<(), Refusal> { panic!("request outside reviewed grammar") };
    let mut temporary_opaque =
        |_: usize| -> Result<(), Refusal> { panic!("temporary fee outside reviewed grammar") };
    let mut retained_request =
        |_: Layout| -> Result<(), Refusal> { panic!("retained request outside reviewed grammar") };
    let mut retained_opaque =
        |_: usize| -> Result<(), Refusal> { panic!("retained fee outside reviewed grammar") };
    let mut temporary = ValueSchemaCreation::new(
        ValueTypeStorageLifetime::pure(),
        &mut request,
        &mut temporary_opaque,
    );
    let mut retained = ValueSchemaCreation::new(
        ValueTypeStorageLifetime::pure(),
        &mut retained_request,
        &mut retained_opaque,
    );
    let failure = preflight_lexsort_structure_construction::<Refusal>(
        &columns,
        None,
        &mut temporary,
        &mut retained,
        &mut |_| Ok(()),
    )
    .unwrap_err();
    assert!(matches!(
        failure,
        CopyConstructionError::Resource(LayoutResourceError::SourceModel)
    ));
}

#[test]
fn single_view_lexsort_admits_its_original_inline_mixed_and_bitmap_allocations() {
    for inline in [true, false] {
        let long_values = (0..83)
            .rev()
            .map(|row| format!("row {row:03} has a non-inline value"))
            .collect::<Vec<_>>();
        let short_values = (0..83)
            .rev()
            .map(|row| format!("{row:03}"))
            .collect::<Vec<_>>();
        let values = if inline { &short_values } else { &long_values };
        let text = values
            .iter()
            .enumerate()
            .map(|(row, value)| (inline || row % 11 != 0).then_some(value.as_str()))
            .collect::<Vec<_>>();
        let binary = text
            .iter()
            .map(|v| v.map(str::as_bytes))
            .collect::<Vec<_>>();
        for (view, offsets) in [
            (
                Arc::new(StringViewArray::from(text.clone())) as ArrayRef,
                Arc::new(StringArray::from(text)) as ArrayRef,
            ),
            (
                Arc::new(BinaryViewArray::from(binary.clone())) as ArrayRef,
                Arc::new(BinaryArray::from(binary)) as ArrayRef,
            ),
        ] {
            // Start at a non-word-aligned bit and cross a word boundary.
            check_single_view_sort(view.slice(5, 75), offsets.slice(5, 75));
        }
    }
}

#[test]
fn list_view_leaf_ranking_admits_colliding_and_cached_tuples_with_nulls() {
    for colliding in [false, true] {
        let text = (0..87)
            .rev()
            .map(|row| {
                if colliding {
                    format!("same 16-byte prefix {row:03}")
                } else {
                    format!("{row:03}: a non-inline value")
                }
            })
            .collect::<Vec<_>>();
        let children = text
            .iter()
            .enumerate()
            .map(|(row, value)| (row % 13 != 0).then_some(value.as_str()))
            .collect::<Vec<_>>();
        let binary = children
            .iter()
            .map(|v| v.map(str::as_bytes))
            .collect::<Vec<_>>();
        for (view, offsets) in [
            (
                Arc::new(StringViewArray::from(children.clone())) as ArrayRef,
                Arc::new(StringArray::from(children)) as ArrayRef,
            ),
            (
                Arc::new(BinaryViewArray::from(binary.clone())) as ArrayRef,
                Arc::new(BinaryArray::from(binary)) as ArrayRef,
            ),
        ] {
            let list = |values: ArrayRef| -> ArrayRef {
                Arc::new(ListArray::new(
                    Arc::new(Field::new("item", values.data_type().clone(), true)),
                    OffsetBuffer::new(vec![0_i32, 3, 6, 8, 40, 42, 87].into()),
                    values,
                    Some(NullBuffer::from(vec![true, true, false, true, true, true])),
                ))
            };
            check_single_view_sort(list(view), list(offsets));
        }
    }
}

fn check_single_view_sort(view: ArrayRef, offsets: ArrayRef) {
    for options in [
        SortOptions {
            descending: false,
            nulls_first: true,
        },
        SortOptions {
            descending: true,
            nulls_first: false,
        },
    ] {
        let sort = [SortColumn {
            values: view.clone(),
            options: Some(options),
        }];
        let offset_sort = [SortColumn {
            values: offsets.clone(),
            options: Some(options),
        }];
        let (_, _, full_output) = observe(&sort, None);
        for limit in [None, Some(0), Some(3)] {
            let (facts, temporary, retained) = observe(&sort, limit);
            assert_eq!(facts.comparator_nodes, 0);
            assert_eq!(facts.comparator_vectors, 0);
            if limit == Some(0) {
                assert_eq!(temporary, 0);
                assert_eq!(full_output - retained, view.len() * size_of::<u32>());
            } else {
                assert!(temporary > 0);
                assert_eq!(
                    retained, full_output,
                    "the View path reserves the full output Vec"
                );
            }
            let (actual, (requested, _, _, _)) =
                crate::source_custody_resources_tests::measured(|| {
                    Arc::new(lexsort_to_indices(&sort, limit).unwrap())
                });
            assert!(requested >= std::mem::size_of_val(actual.as_ref()));
            assert!(retained >= actual.len() * size_of::<u32>());
            assert_eq!(*actual, lexsort_to_indices(&offset_sort, limit).unwrap());
        }
    }
}

#[test]
fn lexical_view_comparator_keeps_original_headers_and_stable_order() {
    let values = StringViewArray::from(vec![
        Some("shared long prefix Z"),
        None,
        Some("a"),
        Some("shared long prefix A"),
    ]);
    let keys: ArrayRef = Arc::new(values);
    let columns = [
        SortColumn {
            values: keys.clone(),
            options: None,
        },
        SortColumn {
            values: Arc::new(Int64Array::from(vec![0, 1, 2, 3])),
            options: None,
        },
    ];
    let (facts, temporary, _) = observe(&columns, None);
    assert_eq!(facts.comparator_nodes, 2);
    assert_eq!(facts.comparator_vectors, 1);
    let (comparator, (requested, _, _, _)) =
        crate::source_custody_resources_tests::measured(|| {
            arrow_ord::ord::make_comparator(keys.as_ref(), keys.as_ref(), SortOptions::default())
                .unwrap()
        });
    assert!(requested > 0);
    assert!(facts.comparator_upper_bytes >= 2 * size_of::<DynComparator>());
    assert!(temporary >= facts.comparator_upper_bytes);
    assert_eq!(comparator(3, 0), std::cmp::Ordering::Less);
    assert_eq!(
        lexsort_to_indices(&columns, None)
            .unwrap()
            .values()
            .as_ref(),
        &[1, 2, 3, 0],
    );
    let (empty, temporary, _) = observe(&columns, Some(0));
    assert_eq!(empty.comparator_nodes, 0);
    assert_eq!(empty.comparator_vectors, 0);
    assert_eq!(temporary, 0);
}

// Reuse the crate's existing System/TLS request observer. Its cumulative
// requested bytes are separate from request count, peak and live stock.
mod take_comparator_allocator_oracle {
    use super::*;

    fn sources() -> Vec<ArrayRef> {
        use arrow_array::types::{Int16Type, UInt8Type};
        use arrow_array::{
            DictionaryArray, Int16Array, Int64Array, ListViewArray, RunArray, UInt8Array,
        };
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![Some(7), None, Some(9)]));
        let view: ArrayRef = Arc::new(StringViewArray::from(vec![
            Some("a long borrowed source value"),
            None,
            Some("second long borrowed value"),
        ]));
        let list: ArrayRef = Arc::new(
            ListViewArray::try_new(
                Arc::new(arrow_schema::Field::new("item", DataType::Int64, true)),
                vec![0_i32, 1, 0].into(),
                vec![2_i32, 1, 0].into(),
                ints.clone(),
                None,
            )
            .unwrap(),
        );
        let run: ArrayRef = Arc::new(
            RunArray::<Int16Type>::try_new(&Int16Array::from(vec![1, 3, 4]), ints.as_ref())
                .unwrap(),
        );
        let dictionary: ArrayRef = Arc::new(
            DictionaryArray::<UInt8Type>::try_new(UInt8Array::from(vec![0, 1, 0]), view.clone())
                .unwrap(),
        );
        let fields = arrow_schema::UnionFields::try_new(
            [5, 99],
            [
                arrow_schema::Field::new("required", DataType::Int64, false),
                arrow_schema::Field::new("nullable", DataType::Int64, true),
            ],
        )
        .unwrap();
        let mut sources = vec![ints, view, list, run, dictionary];
        for dense in [false, true] {
            sources.push(Arc::new(
                arrow_array::UnionArray::try_new(
                    fields.clone(),
                    vec![5_i8, 99, 5].into(),
                    dense.then(|| vec![0_i32, 0, 1].into()),
                    if dense {
                        vec![
                            Arc::new(Int64Array::from(vec![7, 9])),
                            Arc::new(Int64Array::from(vec![None])),
                        ]
                    } else {
                        vec![
                            Arc::new(Int64Array::from(vec![7, 0, 9])),
                            Arc::new(Int64Array::from(vec![None, None, None])),
                        ]
                    },
                )
                .unwrap(),
            ));
        }
        let struct_fields = sources
            .iter()
            .enumerate()
            .filter(|(_, a)| a.len() == 3)
            .map(|(i, a)| {
                Arc::new(arrow_schema::Field::new(
                    format!("field_{i}"),
                    a.data_type().clone(),
                    true,
                ))
            })
            .collect::<Vec<_>>();
        let struct_children = sources.iter().filter(|a| a.len() == 3).cloned().collect();
        sources.push(Arc::new(
            arrow_array::StructArray::try_new(struct_fields.into(), struct_children, None).unwrap(),
        ));
        sources
    }
    #[test]
    fn original_run_take_comparator_source_upper_covers_actual_factory_requests() {
        for source in sources() {
            let bound = original_take_comparator_upper_observed(source.as_ref(), &mut |_| {
                Ok::<_, CopyError>(())
            })
            .unwrap();
            let (comparator, (requested, _, _, _)) =
                crate::source_custody_resources_tests::measured(|| {
                    arrow_ord::ord::make_comparator(
                        source.as_ref(),
                        source.as_ref(),
                        arrow_schema::SortOptions::default(),
                    )
                });
            let comparator = comparator.unwrap();
            // Compare the inline closure payload with the estimate. Library
            // allocator overhead is observed independently.
            assert!(requested >= std::mem::size_of_val(comparator.as_ref()));
            assert!(bound >= std::mem::size_of_val(comparator.as_ref()));
            for row in 0..source.len() {
                assert_eq!(comparator(row, row), std::cmp::Ordering::Equal);
            }
        }
    }
    #[derive(Debug)]
    enum Stop {
        Copy(CopyError),
        Original(Arc<u32>),
    }
    impl From<CopyError> for Stop {
        fn from(source: CopyError) -> Self {
            Self::Copy(source)
        }
    }
    #[test]
    fn original_run_take_comparator_keeps_each_first_work_refusal_without_completion_tail() {
        let source = sources().pop().unwrap();
        let mut baseline = Vec::new();
        original_take_comparator_upper_observed(source.as_ref(), &mut |boundary| {
            baseline.push(boundary);
            Ok::<_, Stop>(())
        })
        .unwrap();
        let cause = Arc::new(73);
        for at in 0..baseline.len() {
            let mut observed = Vec::new();
            let result =
                original_take_comparator_upper_observed(source.as_ref(), &mut |boundary| {
                    observed.push(boundary);
                    if observed.len() == at + 1 {
                        Err(Stop::Original(cause.clone()))
                    } else {
                        Ok(())
                    }
                });
            match result {
                Err(Stop::Original(actual)) => assert!(Arc::ptr_eq(&cause, &actual)),
                Err(Stop::Copy(source)) => panic!("first cause replaced by source: {source:?}"),
                Ok(value) => panic!("first cause lost to success: {value}"),
            }
            assert_eq!(observed, baseline[..=at]);
        }
    }
}
