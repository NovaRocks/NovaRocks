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
use crate::{
    EvaluationInput, ExprEvaluationFailure,
    testkit::{
        PassThroughCallHost,
        filter_conjunction_fixture::{Control, FilterShape, batch, fixture, group},
    },
};
use novarocks_failure_types::kernel_reason::INVALID_CAST_ARGUMENT;
use novarocks_functions::{DataFailureReason, Selection};

#[test]
fn filter_conjunction_actual_pending_error_commits_before_rand_boundary() {
    let f = fixture(
        crate::test_catalogue::comparisons(),
        FilterShape::DateAndRandom,
    );
    let input = batch(&f, &[0], &[Some("not a date")]);
    let mut instance = group(&f);
    let error = instance
        .evaluate(
            EvaluationInput::Batch {
                batch: &input,
                source: None,
            },
            Selection::all(1),
            &Control,
            &mut PassThroughCallHost,
        )
        .unwrap_err();
    let ExprEvaluationFailure::RequiredRow(error) = error else {
        panic!("actual required row error");
    };
    assert_eq!(error.root(), f.roots[0]);
    assert_eq!(error.batch_row(), 0);
    assert_eq!(
        error.error().reason(),
        DataFailureReason::Domain(INVALID_CAST_ARGUMENT)
    );
    assert_eq!(
        instance.constructed_root_call_instances(1),
        0,
        "a terminal row never creates the later actual RAND instance"
    );
}

// Inspect the bound projection itself: evaluating the same Slot twice has the
// same value whether or not its requiredness was checked twice.
#[test]
fn filter_binds_repeated_slots_once_in_original_order() {
    use crate::CompiledFilterConjunctionInstance;
    use crate::testkit::filter_conjunction_fixture::{Predicate, presence_roots};
    let types =
        vec![
            novarocks_scalar_types::FunctionValueType::new(arrow::datatypes::DataType::Int32, true);
            4
        ];
    let predicates = presence_roots(
        crate::test_catalogue::if_only(),
        &types,
        &[Predicate::AllPresent(&[2, 0, 2]), Predicate::Present(3)],
    );
    let filter =
        CompiledFilterConjunctionInstance::try_new_with_allocator(&predicates, &Control, None)
            .unwrap();
    assert_eq!(filter.root_columns(0), [0, 2]);
    assert_eq!(filter.root_columns(1), [3]);
}

#[test]
fn filter_preparation_keeps_outer_captures_and_skips_lambda_parameters() {
    use crate::evaluator::{CompiledExpressionInstance, ObservedControl, Work, lambda_observation};
    use arrow::{
        array::{ArrayRef, Int32Array, ListArray},
        datatypes::Int32Type,
    };
    use std::{
        collections::BTreeSet,
        sync::{Arc, atomic::AtomicBool},
    };
    let items = ListArray::from_iter_primitive::<Int32Type, _, _>([Some([Some(1)])]);
    let columns = [
        ("a", Arc::new(items) as ArrayRef, false),
        ("bias", Arc::new(Int32Array::from(vec![7])), false),
    ];
    let (program, _) = lambda_observation::program("transform(a, x -> x + bias)", &columns);
    let control = ObservedControl {
        original: &Control,
        refused: AtomicBool::new(false),
        operation_aborted: AtomicBool::new(false),
    };
    let mut work: Work<'_, '_> = Work {
        control: &control,
        pending: 0,
        scalar_host: None,
    };
    let mut inputs = BTreeSet::new();
    let root = CompiledExpressionInstance::prepare(
        program,
        novarocks_expression_types::RootOrdinal::new(0),
        Some(&mut inputs),
        &mut work,
    )
    .unwrap();
    assert_eq!(inputs, BTreeSet::from([0, 1]));
    assert_eq!(root.required_input_columns().count(), 2);
}

#[test]
fn direct_presence_requires_a_slot_at_the_actual_child_use() {
    use crate::{
        CompiledFilterConjunctionInstance,
        testkit::filter_conjunction_fixture::{Predicate::*, presence_roots},
    };
    let roots = presence_roots(
        crate::test_catalogue::comparisons(),
        &[novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Utf8,
            true,
        )],
        &[Present(0), PresentDate(0), NestedPresence(0, 2)],
    );
    let filter =
        CompiledFilterConjunctionInstance::try_new_with_allocator(&roots, &Control, None).unwrap();
    assert_eq!(filter.direct_ordinal(0), Some(0));
    assert_eq!(filter.direct_ordinal(1), None);
    assert_eq!(filter.direct_ordinal(2), None);
}
