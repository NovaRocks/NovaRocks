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

#[test]
fn filter_preserves_array_scope_and_stops_before_a_failed_argument_reaches_its_parent() {
    use crate::evaluator::scalar_invocation::{LeafCallObservation, observe_calls};
    use crate::{
        CompiledFilterConjunctionInstance,
        testkit::{
            CountingAllocator,
            frame_fixtures::array::{
                Guard, SourceMode, original_source_program, sparse_filter_input,
            },
        },
    };
    use novarocks_expression_types::RootOrdinal;
    use std::sync::Arc;
    for mode in [SourceMode::Computed, SourceMode::RequiredError] {
        let p = original_source_program(
            crate::test_catalogue::array_source(),
            "ID",
            Guard::Filter,
            mode,
        );
        let batch = sparse_filter_input(&p);
        let mut group = CompiledFilterConjunctionInstance::try_new_with_allocator(
            &[
                (p.unit.clone(), RootOrdinal::new(0)),
                (p.unit.clone(), p.root),
                (p.unit.clone(), p.root),
            ],
            &Control,
            Some(Arc::new(CountingAllocator::new(usize::MAX))),
        )
        .unwrap();
        let (result, calls) = observe_calls(|| {
            group.evaluate(
                EvaluationInput::Batch {
                    batch: &batch,
                    source: None,
                },
                Selection::try_sparse(7, &[1, 3, 5]).unwrap(),
                &Control,
                &mut PassThroughCallHost,
            )
        });
        let invocations = calls
            .into_iter()
            .filter(|call| {
                matches!(
                    call,
                    LeafCallObservation::Rows {
                        explicit_actual_domain: true,
                        ..
                    }
                )
            })
            .collect::<Vec<_>>();
        if mode == SourceMode::Computed {
            result.unwrap();
            assert_eq!(
                invocations,
                [LeafCallObservation::Rows {
                    explicit_actual_domain: true,
                    actual: vec![1, 3, 5],
                    demand: vec![3, 5]
                }]
            );
            continue;
        }
        assert!(invocations.is_empty());
        assert!(matches!(result, Err(ExprEvaluationFailure::RequiredRow(_))));
        // IS NULL's only child is the actual array invocation, whose argument
        // contains a distinct modulo invocation.
        let root = p.unit.root(p.root).unwrap();
        let parent = p.unit.control_flow().uses()[&root.use_id].arguments[0];
        assert!(!group.has_instance(1, parent));
        assert_eq!(group.constructed_root_call_instances(2), 0);
    }
}

#[test]
fn actual_filter_domains_keep_original_columns_through_nested_masks() {
    use super::super::input_source::{ActualInvocationDomain, FrameInput};
    use crate::InputColumnProjection;
    use arrow::{
        array::{ArrayRef, Int32Array},
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    };
    use novarocks_scalar_types::ValueTypeStorageLifetime;
    use std::sync::Arc;
    let schema = Arc::new(Schema::new(
        (0..4)
            .map(|i| Field::new(format!("c{i}"), DataType::Int32, true))
            .collect::<Vec<_>>(),
    ));
    let map = |ids| {
        Arc::new(InputColumnProjection::from_owned(
            ids,
            ValueTypeStorageLifetime::pure(),
        ))
    };
    let physical = map(vec![0, 2, 3]);
    let batch = RecordBatch::try_new(
        Arc::new(schema.project(physical.ordinals()).unwrap()),
        physical
            .ordinals()
            .iter()
            .map(|&i| {
                Arc::new(Int32Array::from_iter_values(
                    (0..7).map(|r| 10 * i as i32 + r),
                )) as ArrayRef
            })
            .collect(),
    )
    .unwrap();
    let input = EvaluationInput::try_projected_observed(
        &batch,
        &schema,
        &physical,
        None,
        &Control,
        |_, _| Ok(true),
    )
    .unwrap();
    for ordinals in [vec![2], vec![]] {
        let needed = map(ordinals);
        let frame = FrameInput::new(input).for_filter(&needed);
        let root = Arc::new(
            ActualInvocationDomain::root(
                frame,
                Selection::try_sparse(7, &[1, 3, 5]).unwrap(),
                &Control,
            )
            .unwrap(),
        );
        let child = root
            .filtered(
                frame,
                &super::super::Positions::Sparse(vec![1, 5]),
                &Control,
            )
            .unwrap();
        let leaf = child
            .filtered(frame, &super::super::Positions::Sparse(vec![5]), &Control)
            .unwrap();
        for domain in [root, child, leaf] {
            assert_eq!(
                domain.shape(),
                (domain.rows().len(), needed.ordinals().len())
            );
            assert!(domain.column(0).is_none());
            assert!(domain.column(3).is_none());
            if needed.ordinals().is_empty() {
                assert!(domain.column(2).is_none());
            } else {
                let column = domain
                    .column(2)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                assert!(
                    column
                        .values()
                        .iter()
                        .copied()
                        .eq(domain.rows().iter().map(|r| 20 + r as i32))
                );
            }
        }
    }
}

#[test]
fn project_domains_filter_original_columns_once_and_keep_empty_projection_rows() {
    use super::super::input_source::{ActualInvocationDomain, FrameInput};
    use crate::{
        InputColumnProjection, InputSourceStorage, InputStorageFailure, ProjectBatch, ProjectSource,
    };
    use arrow::{
        array::{ArrayRef, Int32Array},
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    };
    use novarocks_scalar_types::{FunctionValueType, TypedValueBinding, ValueTypeStorageLifetime};
    use std::sync::Arc;

    struct Source(RecordBatch, FunctionValueType);
    impl InputSourceStorage for Source {
        fn storage_lifetime_observed(
            &self,
            base: ValueTypeStorageLifetime,
            _: &mut dyn FnMut(std::alloc::Layout) -> Result<(), InputStorageFailure>,
        ) -> Result<ValueTypeStorageLifetime, InputStorageFailure> {
            Ok(base)
        }
    }
    impl ProjectSource for Source {
        fn batch(&self) -> &RecordBatch {
            &self.0
        }
        fn storage(&self) -> &dyn InputSourceStorage {
            self
        }
        fn binding(&self, _: usize) -> &TypedValueBinding {
            self.1.typed_binding()
        }
    }
    let schema = Schema::new(
        (0..4)
            .map(|i| Field::new(format!("c{i}"), DataType::Int32, true))
            .collect::<Vec<_>>(),
    );
    let arrays = (0..4)
        .map(|i| Arc::new(Int32Array::from_iter_values((0..7).map(|r| 10 * i + r))) as ArrayRef)
        .collect();
    let source = Source(
        RecordBatch::try_new(Arc::new(schema), arrays).unwrap(),
        FunctionValueType::new(DataType::Int32, true),
    );
    let batch = ProjectBatch::new(&source);
    for columns in [vec![2], vec![]] {
        let needed = Arc::new(InputColumnProjection::from_owned(
            columns,
            ValueTypeStorageLifetime::pure(),
        ));
        let frame = FrameInput::project(&batch, &needed);
        let root =
            Arc::new(ActualInvocationDomain::root(frame, Selection::all(7), &Control).unwrap());
        assert!(root.is_original());
        let middle = root
            .filtered(
                frame,
                &super::super::Positions::Sparse(vec![1, 2, 3, 4, 5]),
                &Control,
            )
            .unwrap();
        let leaf = middle
            .filtered(
                frame,
                &super::super::Positions::Sparse(vec![1, 5]),
                &Control,
            )
            .unwrap();
        assert_eq!(leaf.shape(), (2, needed.ordinals().len()));
        assert!(leaf.column(0).is_none());
        if !needed.ordinals().is_empty() {
            assert_eq!(
                leaf.column(2)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .as_ref(),
                &[21, 25]
            );
        }
    }
}
