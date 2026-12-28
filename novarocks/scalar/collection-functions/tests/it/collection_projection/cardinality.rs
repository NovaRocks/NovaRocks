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

use super::super::structure::check;
use super::*;
use arrow_array::{Int64Array, LargeListArray, ListArray, types::Int32Type};
use novarocks_failure_types::{FailureClass, FailureProjection, RepresentationBoundary};
use novarocks_functions::{
    FunctionArgumentType, FunctionIntrinsicRowError, KernelFailure, RowDataError, SelectedValues,
    authoring::{ArgumentControl, FunctionNullBehavior},
    opaque_memory::OpaqueAllocationHost,
    testkit::{
        CallBinding, CallCase, CountingAllocator, PreparedCallPair,
        scalar::ExpectedRow::{SqlNull, Value},
    },
};

pub(super) fn list(large: bool) -> ArrayRef {
    let rows = [
        Some(vec![Some(1), None, Some(3)]),
        Some(vec![]),
        None,
        Some(vec![Some(4)]),
        Some(vec![None, None]),
    ];
    if large {
        Arc::new(LargeListArray::from_iter_primitive::<Int32Type, _, _>(rows))
    } else {
        Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(rows))
    }
}

fn counts(values: ArrayRef) -> Vec<Option<i64>> {
    values
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .iter()
        .collect()
}

#[test]
fn non_nullable_containers_count_null_children_under_both_overflow_policies() {
    use novarocks_scalar_types::DecimalOverflowPolicy;

    let list = crate::map::list(
        Arc::new(Int32Array::from(vec![
            None,
            Some(7),
            None,
            Some(8),
            None,
            Some(9),
        ])),
        &[0, 3, 3, 5, 6],
        None,
    );
    let map = |sorted| {
        maps(
            Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])),
            Arc::new(Int32Array::from(vec![None, Some(20), None, None, Some(50)])),
            &[0, 2, 2, 4, 5],
            None,
            sorted,
        )
    };
    for (array, expected) in [
        (list, [3, 0, 2, 1]),
        (map(false), [2, 0, 2, 1]),
        (map(true), [2, 0, 2, 1]),
    ] {
        let source = FunctionValueType::new(array.data_type().clone(), false);
        let args = [argument(source.clone())];
        for policy in [
            DecimalOverflowPolicy::ReportError,
            DecimalOverflowPolicy::OutputNull,
        ] {
            let mut case = CallCase::scalar(
                "cardinality",
                catalogue(),
                CallBinding::User("cardinality"),
                &args,
            );
            case.decimal_overflow_policy = policy;
            let control = CompileRecorder::new(None);
            let bound = case.bind(&control).unwrap();
            assert_eq!(
                bound.selected.argument_types[0],
                FunctionArgumentType::Value(source.clone())
            );
            let fresh = case.prepare_fresh(&bound, &control).unwrap();
            let frozen = case
                .prepare_frozen(&bound, fresh.call_contract().effects(), &control)
                .unwrap();
            let pair = PreparedCallPair::try_new(bound, fresh, frozen).unwrap();
            assert!(control.snapshot().violation.is_none());
            for call in [pair.fresh(), pair.frozen()] {
                assert_eq!(call.call_contract().decimal_overflow_policy(), policy);
            }
            let columns = [EvaluatedArgument::Column(&array)];
            for kernel in kernels(&pair) {
                let evaluation = EvaluationRecorder::new(false, None);
                let output = instance(kernel)
                    .evaluate_checked(Selection::all(4), &columns, &evaluation)
                    .unwrap();
                assert!(evaluation.snapshot().violation.is_none());
                assert!(output.errors().is_empty());
                assert_eq!(output.selection().len(), 4);
                assert_eq!(counts(Arc::clone(output.values())), expected.map(Some));
            }
        }
    }
}

#[test]
fn lengths_count_null_elements_keep_large_offsets_and_never_require_key_order() {
    let mut overloads = Vec::new();
    for (a, first) in [
        (list(false), 3),
        (list(true), 3),
        (map(false), 2),
        (map(true), 2),
    ] {
        let expected: ArrayRef = Arc::new(Int64Array::from(vec![
            Some(first),
            Some(0),
            None,
            Some(1),
            Some(2),
        ]));
        let original = a.to_data();
        let pair = check(
            "cardinality",
            std::slice::from_ref(&a),
            &expected,
            &[Value, Value, SqlNull, Value, Value],
        );
        assert_eq!(a.to_data(), original);
        let selected = &pair.bound().selected;
        assert!(
            matches!(&selected.argument_types[0], FunctionArgumentType::Value(source) if source == &ty(&a))
        );
        assert_eq!(
            pair.call_effects().argument_control,
            ArgumentControl::OrderedNull
        );
        assert_eq!(
            pair.call_effects().null_behavior,
            FunctionNullBehavior::Strict
        );
        assert_eq!(
            pair.call_effects().own_row_error,
            FunctionIntrinsicRowError::NoRowError
        );
        overloads.push(selected.overload.clone());
    }
    assert_eq!(overloads[0], overloads[1]);
    assert_eq!(overloads[2], overloads[3]);
    assert_ne!(overloads[0], overloads[2]);
}

#[test]
fn sparse_slice_compact_scalar_and_nonzero_pool_use_their_own_addresses() {
    for a in [list(false), list(true), map(false)] {
        let selection = Selection::try_sparse(4, &[0, 2]).unwrap();
        let sliced = a.slice(1, 4);
        let compact =
            SelectedValues::try_new(selection, a.data_type(), a.slice(3, 2), Box::default())
                .unwrap();
        let pool = pool(&a);
        let non_null = pool.value(3).unwrap();
        let null = pool.value(2).unwrap();
        let scalar = a.slice(4, 1);
        for (input, expected) in [
            (EvaluatedArgument::Column(&sliced), [Some(0), Some(1)]),
            (
                EvaluatedArgument::SelectedColumn(&compact),
                [Some(1), Some(2)],
            ),
            (EvaluatedArgument::Scalar(&scalar), [Some(2), Some(2)]),
            (EvaluatedArgument::Constant(&non_null), [Some(1), Some(1)]),
            (EvaluatedArgument::Constant(&null), [None, None]),
        ] {
            assert_eq!(
                counts(evaluate("cardinality", ty(&a), selection, input)),
                expected
            );
        }
        assert_eq!(non_null.ordinal(), 3);
        assert!(Arc::ptr_eq(non_null.pool().array(), pool.array()));
        assert!(
            evaluate(
                "cardinality",
                ty(&a),
                Selection::try_sparse(a.len(), &[]).unwrap(),
                EvaluatedArgument::Column(&a)
            )
            .is_empty()
        );
    }
}

#[test]
fn lengths_refuse_invalid_bindings_stale_carriers_and_child_failures() {
    let a = list(false);
    for types in [
        vec![],
        vec![ty(&a); 2],
        vec![FunctionValueType::new(DataType::Int64, true)],
    ] {
        let arguments = types.into_iter().map(argument).collect::<Vec<_>>();
        let case = CallCase::scalar(
            "cardinality",
            catalogue(),
            CallBinding::User("cardinality"),
            &arguments,
        );
        assert!(case.bind(&CompileRecorder::new(None)).is_err());
    }
    // UNKNOWN selects a MAP target. Preparation requires the conversion first.
    let unknown = [argument(FunctionValueType::new(DataType::Null, true))];
    let case = CallCase::scalar(
        "cardinality",
        catalogue(),
        CallBinding::User("cardinality"),
        &unknown,
    );
    let control = CompileRecorder::new(None);
    let bound = case.bind(&control).unwrap();
    let [FunctionArgumentType::Value(target)] = bound.selected.argument_types.as_ref() else {
        panic!("expected a single collection target");
    };
    assert!(matches!(target.data_type(), DataType::Map(_, _)));
    assert!(matches!(
        case.prepare_fresh(&bound, &control),
        Err(novarocks_functions::FunctionSpecializationFailure::Binding(
            novarocks_functions::FunctionBindingError::InvalidBinding(_)
        ))
    ));
    let null = a.slice(2, 1);
    let selection = Selection::all(1);
    let failed = SelectedValues::try_new(
        selection,
        a.data_type(),
        null.clone(),
        Box::new([RowDataError::new(0, "required collection child failed")]),
    )
    .unwrap();
    let empty = a.slice(0, 0);
    let wide = list(true).slice(0, 1);
    let unordered = map(false).slice(0, 1);
    for (binding, input) in [
        (ty(&a), EvaluatedArgument::Column(&empty)),
        (ty(&a), EvaluatedArgument::SelectedColumn(&failed)),
        (ty(&a), EvaluatedArgument::Column(&wide)),
        (ty(&map(true)), EvaluatedArgument::Column(&unordered)),
        (
            ty(&a).with_nullable(false).unwrap(),
            EvaluatedArgument::Column(&null),
        ),
    ] {
        for kernel in kernels(&prepare("cardinality", &[binding])) {
            let mut runtime = instance(kernel);
            let failure = runtime
                .evaluate(selection, &[input], &EvaluationRecorder::new(false, None))
                .unwrap_err();
            assert_eq!(failure.failure_fact().class(), FailureClass::Invariant);
            let after = EvaluationRecorder::new(false, None);
            assert_eq!(
                runtime.evaluate(selection, &[input], &after).unwrap_err(),
                KernelFailure::InstanceFailed
            );
            assert!(after.snapshot().events.is_empty());
        }
    }
}

#[test]
fn bigint_layout_refusal_is_distinct_from_a_host_refusal() {
    let a = list(false).slice(0, 1);
    for kernel in kernels(&prepare("cardinality", &[ty(&a)])) {
        let args = [EvaluatedArgument::Scalar(&a)];
        let n = isize::MAX as usize / size_of::<i64>() + 1;
        let failure = instance(kernel.clone())
            .evaluate(
                Selection::all(n),
                &args,
                &EvaluationRecorder::new(false, None),
            )
            .unwrap_err();
        assert_eq!(
            failure.failure_fact().representation().unwrap().boundary,
            RepresentationBoundary::SingleOutput
        );
        // This writer declares a resource profile. Its caller funds the output
        // before evaluation, so there is no second reservation in the row body.
        let profile = kernel.invocation_resource_profile().unwrap();
        let request = profile.requests_for(Selection::all(1), &args).unwrap();
        let host = CountingAllocator::new(0);
        assert_eq!(
            host.reserve_opaque(request.bytes()),
            Err(KernelFailure::ResourceExhausted)
        );
        assert_eq!(host.outstanding(), 0);
    }
}
