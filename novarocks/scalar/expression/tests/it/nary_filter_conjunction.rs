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

use arrow::array::BooleanArray;
use novarocks_expression::{
    CompiledFilterConjunctionInstance, EvaluationInput,
    testkit::{
        PassThroughCallHost,
        guarded_fixtures::{
            NARY_CONTROL as Control,
            nary::{batch, filter_roots},
        },
    },
};
use novarocks_functions::Selection;
use novarocks_scalar_types::EvaluationDemand;
use std::collections::BTreeMap;

#[test]
fn filter_conjunction_actual_repeated_definition_distinct_use_order_and_wide_roots() {
    for width in [3, 4, 320] {
        let (unit, predicates) = filter_roots(crate::catalogue::if_only(), width);
        let mut distinct = BTreeMap::new();
        let mut definitions = vec![];
        assert_eq!(predicates.len(), width);
        for (ordinal, &root) in predicates.iter().enumerate() {
            let use_id = unit.root(root).unwrap().use_id;
            assert!(distinct.insert(use_id, ordinal).is_none());
            let invocation = &unit.control_flow().uses()[&use_id];
            assert_eq!(invocation.context.demand, EvaluationDemand::TruthOnly);
            definitions.push(invocation.definition);
        }
        if width > 3 {
            assert_eq!(definitions[0], definitions[3]);
        }
        let input = batch(
            &unit,
            [
                vec![Some(true), None, Some(true)],
                vec![Some(true), Some(true), Some(true)],
                vec![Some(true), Some(false), None],
            ],
        );
        let roots = predicates
            .iter()
            .map(|&root| (unit.clone(), root))
            .collect::<Vec<_>>();
        let mut instance =
            CompiledFilterConjunctionInstance::try_new_with_allocator(&roots, &Control, None)
                .unwrap();
        let actual = instance
            .evaluate(
                EvaluationInput::Batch {
                    batch: &input,
                    source: None,
                },
                Selection::all(3),
                &Control,
                &mut PassThroughCallHost,
            )
            .unwrap();
        let boolean = actual.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert_eq!(
            boolean.iter().collect::<Vec<_>>(),
            vec![Some(true), Some(false), Some(false)]
        );
        let sparse = instance
            .evaluate(
                EvaluationInput::Batch {
                    batch: &input,
                    source: None,
                },
                Selection::try_sparse(3, &[0, 2]).unwrap(),
                &Control,
                &mut PassThroughCallHost,
            )
            .unwrap();
        assert_eq!(
            sparse
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(true), Some(false)]
        );
    }
}

use arrow::{
    array::{ArrayRef, Int32Array},
    datatypes::{DataType, Schema},
    record_batch::RecordBatch,
};
use novarocks_expression::{
    CompiledExpressionInstance, ExprEvaluationFailure, InputColumnProjection,
    testkit::filter_conjunction_fixture::{Predicate::*, bits, presence_roots},
};
use novarocks_functions::{KernelFailure, ScalarInvocationActivation, ScalarInvocationScope};
use novarocks_scalar_types::{FunctionValueType, ValueTypeStorageLifetime};
use std::sync::Arc;

#[test]
fn only_reached_predicates_validate_required_input_values() {
    let nullable = FunctionValueType::new(DataType::Int32, true);
    let roots = presence_roots(
        crate::catalogue::if_only(),
        &[
            nullable.clone(),
            nullable.clone(),
            nullable,
            FunctionValueType::new(DataType::Int32, false),
        ],
        &[Present(2), Present(3)],
    );
    let schema = Arc::new(Schema::new(
        roots[0].0.scopes()[0]
            .schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone().with_nullable(true))
            .collect::<Vec<_>>(),
    ));
    let selected = Selection::all(3);
    for date in [Some(1), None] {
        let other = Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef;
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                other.clone(),
                other,
                Arc::new(Int32Array::from(vec![date, Some(2), Some(3)])),
                Arc::new(Int32Array::from(vec![None, Some(2), Some(3)])),
            ],
        )
        .unwrap();
        let input = EvaluationInput::Batch {
            batch: &batch,
            source: None,
        };
        let run = |n, selection| {
            CompiledFilterConjunctionInstance::try_new_with_allocator(&roots[..n], &Control, None)
                .unwrap()
                .evaluate(input, selection, &Control, &mut PassThroughCallHost)
        };
        assert_eq!(
            bits(&run(1, selected).unwrap()),
            [Some(date.is_some()), Some(true), Some(true)]
        );
        assert_eq!(
            bits(&run(2, Selection::try_sparse(3, &[1, 2]).unwrap()).unwrap()),
            [Some(true); 2]
        );
        // An independent root checks only the columns it reads, whether or not
        // its batch is shared with a root that reads the bad row.
        let shared = novarocks_expression::EvaluationBatch::new(input);
        let root = |n: usize| {
            CompiledExpressionInstance::try_new(roots[n].0.clone(), roots[n].1, &Control).unwrap()
        };
        let on_batch = |instance: &mut CompiledExpressionInstance, rows| {
            instance.evaluate_on_batch(
                &shared,
                ScalarInvocationScope::new(rows, rows),
                ScalarInvocationActivation::Activated,
                &Control,
                &mut PassThroughCallHost,
            )
        };
        let expected = [Some(date.is_some()), Some(true), Some(true)];
        let alone = root(0)
            .evaluate(
                input,
                ScalarInvocationScope::new(selected, selected),
                ScalarInvocationActivation::Activated,
                &Control,
                &mut PassThroughCallHost,
            )
            .unwrap();
        assert_eq!(bits(&alone.into_parts().1), expected);
        assert_eq!(
            bits(&on_batch(&mut root(0), selected).unwrap().into_parts().1),
            expected
        );
        let rows = Selection::try_sparse(3, &[1, 2]).unwrap();
        assert_eq!(
            bits(&on_batch(&mut root(1), rows).unwrap().into_parts().1),
            [Some(true); 2]
        );
        let mut reading = root(1);
        let Err(ExprEvaluationFailure::Kernel(cause)) = on_batch(&mut reading, selected) else {
            panic!("expected required slot failure")
        };
        assert!(matches!(cause, KernelFailure::InvalidProgram(_)));
        assert!(matches!(
            on_batch(&mut reading, rows),
            Err(ExprEvaluationFailure::Kernel(KernelFailure::InstanceFailed))
        ));
        if date.is_some() {
            assert!(
                matches!(run(2,selected),Err(ExprEvaluationFailure::Kernel(actual)) if actual==cause)
            );
        } else {
            assert_eq!(
                bits(&run(2, selected).unwrap()),
                [Some(false), Some(true), Some(true)]
            );
        }
    }
}

#[test]
fn projected_predicates_check_missing_slots_only_on_entry() {
    let roots = presence_roots(
        crate::catalogue::if_only(),
        &vec![FunctionValueType::new(DataType::Int32, true); 4],
        &[AllPresent(&[2, 0, 2]), Present(1)],
    );
    let schema = roots[0].0.scopes()[0].schema();
    let projection = Arc::new(InputColumnProjection::from_owned(
        vec![0, 2, 3],
        ValueTypeStorageLifetime::pure(),
    ));
    let compact = Arc::new(schema.project(projection.ordinals()).unwrap());
    let column = |a, b| Arc::new(Int32Array::from(vec![a, b])) as ArrayRef;
    let batch = RecordBatch::try_new(
        compact,
        vec![
            column(Some(1), Some(2)),
            column(None, Some(7)),
            column(Some(1), None),
        ],
    )
    .unwrap();
    let input = EvaluationInput::try_projected_observed(
        &batch,
        schema,
        &projection,
        None,
        &Control,
        |_, _| Ok(true),
    )
    .unwrap();
    let run = |n, selection| {
        CompiledFilterConjunctionInstance::try_new_with_allocator(&roots[..n], &Control, None)
            .unwrap()
            .evaluate(input, selection, &Control, &mut PassThroughCallHost)
    };
    assert_eq!(
        bits(&run(1, Selection::all(2)).unwrap()),
        [Some(false), Some(true)]
    );
    assert_eq!(
        bits(&run(2, Selection::try_sparse(2, &[0]).unwrap()).unwrap()),
        [Some(false)]
    );
    for selection in [Selection::all(2), Selection::try_sparse(2, &[]).unwrap()] {
        assert!(matches!(
            run(2, selection),
            Err(ExprEvaluationFailure::Kernel(
                KernelFailure::InvalidProgram(_)
            ))
        ));
    }
}

#[test]
fn compact_predicates_resolve_dictionaries_by_original_column() {
    use arrow::array::{DictionaryArray, StringArray};
    use arrow::datatypes::{Field, Int32Type};
    use novarocks_expression::testkit::CountingAllocator;
    let number = FunctionValueType::new(DataType::Int32, true);
    let text = FunctionValueType::new(DataType::Utf8, true);
    let roots = presence_roots(
        crate::catalogue::if_only(),
        &[number.clone(), number, text.clone(), text],
        &[Present(2), Present(3)],
    );
    let schema = roots[0].0.scopes()[0].schema();
    let projection = Arc::new(InputColumnProjection::from_owned(
        vec![0, 2, 3],
        ValueTypeStorageLifetime::pure(),
    ));
    let keys = Int32Array::from(vec![0, 0, 1, 1, 0, 2, 2]);
    let dictionary = |items: Vec<Option<&str>>| {
        Arc::new(
            DictionaryArray::<Int32Type>::try_new(keys.clone(), Arc::new(StringArray::from(items)))
                .unwrap(),
        ) as ArrayRef
    };
    let columns = vec![
        Arc::new(Int32Array::from(vec![0; 7])) as ArrayRef,
        dictionary(vec![Some("x"), Some("y"), None]),
        dictionary(vec![None, Some("q"), Some("r")]),
    ];
    let fields = columns
        .iter()
        .zip(projection.ordinals())
        .map(|(col, &i)| Field::new(schema.field(i).name(), col.data_type().clone(), true))
        .collect::<Vec<_>>();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    let input = EvaluationInput::try_projected_observed(
        &batch,
        schema,
        &projection,
        None,
        &Control,
        |_, _| Ok(true),
    )
    .unwrap();
    let tracker = Arc::new(CountingAllocator::new(usize::MAX));
    let mut filter = CompiledFilterConjunctionInstance::try_new_with_allocator(
        &roots,
        &Control,
        Some(tracker.clone()),
    )
    .unwrap();
    let result = filter
        .evaluate(
            input,
            Selection::try_sparse(7, &[1, 3, 5]).unwrap(),
            &Control,
            &mut PassThroughCallHost,
        )
        .unwrap();
    assert_eq!(bits(&result), [Some(false), Some(true), Some(false)]);
    drop(filter);
    assert_eq!(tracker.outstanding(), 0);
}
