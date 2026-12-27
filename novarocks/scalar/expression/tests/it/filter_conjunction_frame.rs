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
use novarocks_expression::{
    EvaluationInput,
    testkit::{
        PassThroughCallHost,
        filter_conjunction_fixture::{Control, FilterShape, batch, bits, fixture, group},
    },
};
use novarocks_functions::Selection;

#[test]
fn filter_conjunction_actual_rand_domains_and_cross_batch_values() {
    let f = fixture(crate::catalogue::comparisons(), FilterShape::CountAndRandom);
    let mut narrow = group(&f);
    let mut guarded = group(&f);
    let selected = batch(&f, &[0, 0, 0], &[]);
    let rejected = batch(&f, &[0, 1, 0], &[]);
    let a = bits(
        &narrow
            .evaluate(
                EvaluationInput::Batch {
                    batch: &selected,
                    source: None,
                },
                Selection::try_sparse(3, &[0, 2]).unwrap(),
                &Control,
                &mut PassThroughCallHost,
            )
            .unwrap(),
    );
    let b = bits(
        &guarded
            .evaluate(
                EvaluationInput::Batch {
                    batch: &rejected,
                    source: None,
                },
                Selection::all(3),
                &Control,
                &mut PassThroughCallHost,
            )
            .unwrap(),
    );
    assert_eq!(a, [Some(true), Some(true)]);
    assert_eq!(b, [Some(true), Some(false), Some(true)]);
    assert_eq!(
        bits(
            &narrow
                .evaluate(
                    EvaluationInput::Batch {
                        batch: &selected,
                        source: None
                    },
                    Selection::all(3),
                    &Control,
                    &mut PassThroughCallHost,
                )
                .unwrap()
        ),
        bits(
            &guarded
                .evaluate(
                    EvaluationInput::Batch {
                        batch: &selected,
                        source: None
                    },
                    Selection::all(3),
                    &Control,
                    &mut PassThroughCallHost,
                )
                .unwrap()
        )
    );
}

#[test]
fn direct_presence_filters_sliced_words_and_sparse_rows_across_batches() {
    use arrow::{
        array::{ArrayRef, Int32Array},
        datatypes::DataType,
        record_batch::RecordBatch,
    };
    use novarocks_expression::{
        CompiledFilterConjunctionInstance,
        testkit::filter_conjunction_fixture::{Predicate::Present, presence_roots},
    };
    use novarocks_scalar_types::FunctionValueType;
    use std::sync::Arc;
    let predicates = presence_roots(
        crate::catalogue::if_only(),
        &vec![FunctionValueType::new(DataType::Int32, true); 3],
        &[Present(2), Present(0), Present(1)],
    );
    let mut filter =
        CompiledFilterConjunctionInstance::try_new_with_allocator(&predicates, &Control, None)
            .unwrap();
    for n in [4, 0, 64, 65, 137, 1025] {
        for mode in 0..3 {
            let cols = [2usize, 3, 1].map(|missing| {
                let array = Int32Array::from_iter((0..n + 5).map(|i| match mode {
                    0 => Some(1),
                    1 => None,
                    _ => ((i + 3) % 4 != missing).then_some(1),
                }));
                Arc::new(array.slice(5, n)) as ArrayRef
            });
            let batch = RecordBatch::try_new(
                predicates[0].0.scopes()[0].schema().clone(),
                Vec::from(cols),
            )
            .unwrap();
            let sparse = (0..n).filter(|r| r % 4 != 1).collect::<Vec<_>>();
            for selected in [
                Selection::all(n),
                Selection::try_sparse(n, &sparse).unwrap(),
            ] {
                let output = filter
                    .evaluate(
                        EvaluationInput::Batch {
                            batch: &batch,
                            source: None,
                        },
                        selected,
                        &Control,
                        &mut PassThroughCallHost,
                    )
                    .unwrap();
                let expected = selected
                    .iter()
                    .map(|r| Some(mode == 0 || mode == 2 && r % 4 == 0))
                    .collect::<Vec<_>>();
                assert_eq!(bits(&output), expected);
            }
        }
    }
}

#[test]
fn direct_and_cast_predicates_preserve_earliest_selected_error() {
    use arrow::{
        array::{Int32Array, StringArray},
        datatypes::DataType,
        record_batch::RecordBatch,
    };
    use novarocks_expression::{
        CompiledFilterConjunctionInstance, ExprEvaluationFailure,
        testkit::filter_conjunction_fixture::{Predicate::*, presence_roots},
    };
    use novarocks_scalar_types::FunctionValueType;
    use std::sync::Arc;
    let text = FunctionValueType::new(DataType::Utf8, true);
    let roots = presence_roots(
        crate::catalogue::comparisons(),
        &[
            FunctionValueType::new(DataType::Int32, true),
            text.clone(),
            text,
        ],
        &[Present(0), PresentDate(1), Present(2), PresentDate(2)],
    );
    let ok = "2020-01-01";
    let batch = RecordBatch::try_new(
        roots[0].0.scopes()[0].schema().clone(),
        vec![
            Arc::new(Int32Array::from(vec![
                Some(1),
                None,
                Some(1),
                Some(1),
                Some(1),
                Some(1),
            ])),
            Arc::new(StringArray::from(vec![ok, "bad", ok, ok, ok, "bad"])),
            Arc::new(StringArray::from(vec![ok, "bad", ok, "bad", ok, ok])),
        ],
    )
    .unwrap();
    let run = |rows: &[usize]| {
        CompiledFilterConjunctionInstance::try_new_with_allocator(&roots, &Control, None)
            .unwrap()
            .evaluate(
                EvaluationInput::Batch {
                    batch: &batch,
                    source: None,
                },
                Selection::try_sparse(6, rows).unwrap(),
                &Control,
                &mut PassThroughCallHost,
            )
    };
    assert_eq!(
        bits(&run(&[1, 2, 4]).unwrap()),
        [Some(false), Some(true), Some(true)]
    );
    let ExprEvaluationFailure::RequiredRow(row) = run(&[1, 3, 5]).unwrap_err() else {
        panic!("expected date failure")
    };
    assert_eq!(row.root(), roots[3].1);
    assert_eq!(row.batch_row(), 3);
    assert_eq!(row.error().selected_ordinal(), 1);
}

#[test]
fn presence_uses_the_current_physical_carrier_and_dictionary_source() {
    use arrow::{
        array::{Array, ArrayRef, DictionaryArray, Int32Array, StringArray},
        datatypes::{DataType, Field, Int32Type, Schema},
        record_batch::RecordBatch,
    };
    use novarocks_expression::{
        CompiledFilterConjunctionInstance,
        testkit::CountingAllocator,
        testkit::filter_conjunction_fixture::{Predicate::Present, presence_roots},
    };
    use novarocks_scalar_types::FunctionValueType;
    use std::sync::Arc;
    let roots = presence_roots(
        crate::catalogue::if_only(),
        &[FunctionValueType::new(DataType::Utf8, true)],
        &[Present(0)],
    );
    let tracker = Arc::new(CountingAllocator::new(usize::MAX));
    let mut filter = CompiledFilterConjunctionInstance::try_new_with_allocator(
        &roots,
        &Control,
        Some(tracker.clone()),
    )
    .unwrap();
    let plain = Arc::new(StringArray::from(vec![Some("a"), None, Some("c")])) as ArrayRef;
    let encoded = |a, b| {
        Arc::new(
            DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(vec![None, Some(1), Some(0)]),
                Arc::new(StringArray::from(vec![a, b, None])),
            )
            .unwrap(),
        ) as ArrayRef
    };
    for (source, expected) in [
        (plain.clone(), [true, false, true]),
        (encoded(None, Some("x")), [false, true, false]),
        (encoded(Some("y"), None), [false, false, true]),
        (plain, [true, false, true]),
    ] {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "c0",
            source.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![source]).unwrap();
        let result = filter
            .evaluate(
                EvaluationInput::Batch {
                    batch: &batch,
                    source: None,
                },
                Selection::all(3),
                &Control,
                &mut PassThroughCallHost,
            )
            .unwrap();
        assert_eq!(bits(&result), expected.map(Some));
    }
    drop(filter);
    assert_eq!(tracker.outstanding(), 0);
}
