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

use super::{catalogue, kernels, prepare};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, ListArray, StringArray,
    StringViewArray, StructArray, types::Int32Type,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field};
use novarocks_functions::testkit::checked_evaluation::CheckedScalar;
use novarocks_functions::{
    DataFailureReason, EvaluatedArgument, FunctionArgument, FunctionArgumentType,
    FunctionBindingError, FunctionId, FunctionIntrinsicRowError, FunctionValueType,
    ScalarEvaluationInstance, Selection,
    authoring::{
        ArgumentControl, FunctionNullBehavior, row::kernel_reason::INVALID_FUNCTION_ARGUMENT,
    },
    testkit::{
        CallBinding, CallCase, CompileRecorder, CountingAllocator, EvaluationRecorder,
        PreparedCallPair,
        scalar::{
            ExpectedRow::{self, SqlNull, Value},
            ScalarCase, check_scalar,
        },
    },
};
use novarocks_scalar_types::OperatorFunction;
use std::sync::Arc;

pub(super) fn ty(values: &ArrayRef) -> FunctionValueType {
    FunctionValueType::new(values.data_type().clone(), true)
}

pub(super) fn argument(value_type: FunctionValueType) -> FunctionArgument {
    FunctionArgument::Value {
        value_type,
        constant: None,
    }
}

pub(super) fn invalid(message: &'static str) -> ExpectedRow<'static> {
    ExpectedRow::RowError {
        reason: DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
        message,
        public_diagnostic: None,
    }
}

// Exercise the actual installed overload with the original public or trusted
// entry, then require the same result from an exact replay of the selection.
pub(super) fn check(
    name: &str,
    columns: &[ArrayRef],
    expected: &ArrayRef,
    rows: &[ExpectedRow<'_>],
) -> PreparedCallPair {
    let args = columns.iter().map(|c| argument(ty(c))).collect::<Vec<_>>();
    let id;
    let binding = match name {
        "__array_subscript" => CallBinding::Operator(OperatorFunction::ArraySubscript),
        "__map_subscript" => {
            id = FunctionId::try_new("builtin.scalar/__map_subscript/v1").unwrap();
            CallBinding::Trusted(&id)
        }
        _ => CallBinding::User(name),
    };
    let call = CallCase::scalar(name, catalogue(), binding, &args);
    let input = columns
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    let result = FunctionValueType::new(expected.data_type().clone(), name != "__array_literal");
    let case = ScalarCase::new(call, expected.len(), &input, &result, Some(expected), rows);
    let pair = check_scalar(&case).unwrap().pair;
    let bound = pair.bound();
    let exact = CallBinding::Exact {
        function: &bound.function_id,
        overload: &bound.selected.overload,
    };
    let mut replay = CallCase::scalar(name, catalogue(), exact, &args);
    replay.request.expected_result_type = Some(&result);
    assert_eq!(
        replay.bind(&CompileRecorder::new(None)).unwrap().selected,
        bound.selected
    );
    for kernel in kernels(&pair) {
        assert!(kernel.permits_selected_row_reuse());
        for i in 0..columns.len() {
            assert!(kernel.supports_scalar_broadcast(i));
        }
        assert!(!kernel.supports_scalar_broadcast(columns.len()));
    }
    pair
}

fn list(child: ArrayRef, offsets: Vec<i32>, valid: Option<Vec<bool>>, nullable: bool) -> ArrayRef {
    Arc::new(ListArray::new(
        Arc::new(Field::new_list_field(child.data_type().clone(), nullable)),
        OffsetBuffer::new(offsets.into()),
        child,
        valid.map(NullBuffer::from),
    ))
}

pub(super) fn integers(rows: impl IntoIterator<Item = Option<Vec<Option<i32>>>>) -> ArrayRef {
    Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(rows))
}

#[test]
fn literal_is_public_and_counts_null_elements_in_every_selected_row() {
    let name = "__array_literal";
    let public = catalogue()
        .public_function_overloads()
        .find(|row| row.name == name)
        .unwrap();
    assert_eq!(
        (public.argument_types, public.return_type),
        ("T...", "array(T)")
    );
    let empty = list(
        Arc::new(arrow_array::NullArray::new(0)),
        vec![0; 5],
        None,
        true,
    );
    let pair = check(name, &[], &empty, &[Value, Value, Value, Value]);
    assert_eq!(&pair.bound().selected.overload, public.overload_id);
    assert_eq!(
        pair.call_effects().null_behavior,
        FunctionNullBehavior::CalledOnNull
    );
    assert_eq!(
        pair.call_effects().argument_control,
        ArgumentControl::OrderedNull
    );
    assert_eq!(
        pair.call_effects().own_row_error,
        FunctionIntrinsicRowError::NoRowError
    );

    let left = Arc::new(Int32Array::from(vec![Some(7), None, Some(3), None]));
    let right = Arc::new(Int32Array::from(vec![None, None, Some(8), Some(9)]));
    let expected = integers([
        Some(vec![Some(7), None]),
        Some(vec![None, None]),
        Some(vec![Some(3), Some(8)]),
        Some(vec![None, Some(9)]),
    ]);
    check(
        name,
        &[left, right],
        &expected,
        &[Value, Value, Value, Value],
    );
}

#[test]
fn literal_infers_named_rows_from_originals_and_owns_the_rejection() {
    let name = "__array_literal";
    let row = |name: &str, nullable| {
        FunctionValueType::new(
            DataType::Struct(vec![Field::new(name, DataType::Int32, false)].into()),
            nullable,
        )
    };
    let types = [row("QuotedField", false), row("QuotedField", true)];
    let pair = prepare(name, &types);
    let bound = pair.bound();
    assert_eq!(
        &*bound.selected.argument_types,
        &types.clone().map(FunctionArgumentType::Value)
    );
    for kernel in kernels(&pair) {
        let result = kernel.contract().result_type();
        assert!(!result.nullable());
        assert_eq!(result.child_at(0).unwrap(), types[1]);
    }
    let good = types.map(argument);
    let bad = [
        argument(row("QuotedField", false)),
        argument(row("other", true)),
    ];
    for binding in [
        CallBinding::User(name),
        CallBinding::Exact {
            function: &bound.function_id,
            overload: &bound.selected.overload,
        },
    ] {
        let control = CompileRecorder::new(None);
        let call = CallCase::scalar(name, catalogue(), binding, &good);
        assert_eq!(call.bind(&control).unwrap().selected, bound.selected);
        let call = CallCase::scalar(name, catalogue(), binding, &bad);
        assert!(
            matches!(call.bind(&control), Err(FunctionBindingError::UnavailableImplementation(id)) if id == bound.selected.overload)
        );
    }
}

#[test]
fn slice_clips_wide_positions_and_rejects_zero_before_negative_length() {
    let lists = integers((0..8).map(|row| match row {
        4 | 5 => Some(vec![]),
        6 => None,
        _ => Some(vec![Some(1), None, Some(3)]),
    }));
    let starts = Arc::new(Int64Array::from(vec![
        2,
        -2,
        i64::MIN,
        i64::MAX,
        0,
        1,
        0,
        -3,
    ]));
    let lengths = Arc::new(Int64Array::from(vec![
        i64::MAX,
        i64::MAX,
        2,
        2,
        -1,
        i64::MIN,
        -1,
        1,
    ]));
    let expected = integers([
        Some(vec![None, Some(3)]),
        Some(vec![None, Some(3)]),
        Some(vec![]),
        Some(vec![]),
        None,
        None,
        None,
        Some(vec![Some(1)]),
    ]);
    check(
        "slice",
        &[lists, starts, lengths],
        &expected,
        &[
            Value,
            Value,
            Value,
            Value,
            invalid("SQL array indices start at 1"),
            invalid("length must be greater than or equal to 0"),
            SqlNull,
            Value,
        ],
    );
}

#[test]
fn reverse_preserves_elements_and_flatten_skips_hidden_ranges() {
    let child = Arc::new(Int32Array::from(vec![
        Some(1),
        None,
        Some(99),
        Some(3),
        Some(5),
        Some(6),
    ]));
    let inner = list(
        child,
        vec![0, 2, 3, 4, 4, 6],
        Some(vec![true, false, true, true, true]),
        true,
    );
    let outer = list(
        inner,
        vec![0, 3, 3, 4, 5],
        Some(vec![true, false, true, true]),
        true,
    );
    let expected = integers([
        Some(vec![Some(1), None, Some(3)]),
        None,
        Some(vec![]),
        Some(vec![Some(5), Some(6)]),
    ]);
    check(
        "flatten",
        &[outer],
        &expected,
        &[Value, SqlNull, Value, Value],
    );
    let reversed = integers([
        Some(vec![Some(3), None, Some(1)]),
        None,
        Some(vec![]),
        Some(vec![Some(6), Some(5)]),
    ]);
    check(
        "reverse",
        &[expected],
        &reversed,
        &[Value, SqlNull, Value, Value],
    );
}

#[test]
fn unknown_array_inputs_freeze_the_required_list_depth() {
    let array = |ty| DataType::List(Arc::new(Field::new_list_field(ty, true)));
    let nested = array(array(DataType::Null));
    for (name, originals, expected) in [
        ("flatten", vec![DataType::Null], vec![nested.clone()]),
        ("flatten", vec![array(DataType::Null)], vec![nested]),
        (
            "zip",
            vec![DataType::Null, array(DataType::Int32)],
            vec![array(DataType::Null), array(DataType::Int32)],
        ),
    ] {
        let args = originals
            .into_iter()
            .map(|ty| argument(FunctionValueType::new(ty, true)))
            .collect::<Vec<_>>();
        let call = CallCase::scalar(name, catalogue(), CallBinding::User(name), &args);
        let selected = call.bind(&CompileRecorder::new(None)).unwrap();
        let targets = expected
            .into_iter()
            .map(|ty| FunctionValueType::new(ty, true))
            .collect::<Vec<_>>();
        assert_eq!(prepare(name, &targets).bound().selected, selected.selected);
    }
}

#[test]
fn zip_freezes_four_ordered_shapes_and_pads_only_the_short_fields() {
    let signatures = catalogue()
        .public_function_overloads()
        .filter(|row| row.name == "zip")
        .collect::<Vec<_>>();
    assert_eq!(signatures.len(), 4);
    let left = integers([
        Some(vec![Some(3), None]),
        None,
        Some(vec![]),
        Some(vec![Some(4)]),
    ]);
    let short = |child| list(child, vec![0, 1, 1, 1, 2], None, true);
    let inputs = [
        left,
        list(
            Arc::new(Int64Array::from(vec![2, 7, 8])),
            vec![0, 1, 1, 1, 3],
            None,
            true,
        ),
        short(Arc::new(StringArray::from(vec!["alpha", "omega"]))),
        short(Arc::new(BooleanArray::from(vec![true, false]))),
        short(Arc::new(Float64Array::from(vec![1.5, 2.5]))),
    ];
    let fields: [ArrayRef; 5] = [
        Arc::new(Int32Array::from(vec![Some(3), None, Some(4), None])),
        Arc::new(Int64Array::from(vec![Some(2), None, Some(7), Some(8)])),
        Arc::new(StringViewArray::from(vec![
            Some("alpha"),
            None,
            Some("omega"),
            None,
        ])),
        Arc::new(BooleanArray::from(vec![
            Some(true),
            None,
            Some(false),
            None,
        ])),
        Arc::new(Float64Array::from(vec![Some(1.5), None, Some(2.5), None])),
    ];
    for (i, public) in signatures.iter().enumerate() {
        let n = i + 2;
        let vars = (1..=n).map(|j| format!("T{j}")).collect::<Vec<_>>();
        assert_eq!(
            public.argument_types,
            vars.iter()
                .map(|v| format!("array({v})"))
                .collect::<Vec<_>>()
                .join(", ")
        );
        assert_eq!(
            public.return_type,
            format!("array(row({}))", vars.join(","))
        );
        let cols = fields[..n].to_vec();
        let names = cols
            .iter()
            .map(|v| Field::new("", v.data_type().clone(), true))
            .collect::<Vec<_>>();
        let rows = Arc::new(StructArray::new(names.into(), cols, None));
        let expected = list(
            rows,
            vec![0, 2, 2, 2, 4],
            Some(vec![true, false, true, true]),
            false,
        );
        let pair = check(
            "zip",
            &inputs[..n],
            &expected,
            &[Value, SqlNull, Value, Value],
        );
        assert_eq!(&pair.bound().selected.overload, public.overload_id);
    }
    for arity in [1, 6] {
        let args = vec![argument(ty(&inputs[0])); arity];
        let call = CallCase::scalar("zip", catalogue(), CallBinding::User("zip"), &args);
        assert!(matches!(
            call.bind(&CompileRecorder::new(None)),
            Err(FunctionBindingError::NoMatchingOverload)
        ));
    }
}

#[test]
fn sliced_zip_funds_the_last_child_alias_and_refunds_failed_calls() {
    let left = integers([
        Some(vec![]),
        Some(vec![Some(3), None]),
        Some(vec![Some(99)]),
        Some(vec![]),
    ])
    .slice(1, 3);
    let right = list(
        Arc::new(StringArray::from(vec![
            "discard",
            "longer than inline",
            "skip",
        ])),
        vec![0, 1, 2, 3, 3],
        None,
        true,
    )
    .slice(1, 3);
    let pair = prepare("zip", &[ty(&left), ty(&right)]);
    let args = [
        EvaluatedArgument::Column(&left),
        EvaluatedArgument::Column(&right),
    ];
    let selected = Selection::try_sparse(3, &[0, 2]).unwrap();
    for kernel in kernels(&pair) {
        let host = Arc::new(CountingAllocator::new(usize::MAX));
        let control = EvaluationRecorder::new(false, None);
        let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
            kernel.clone(),
            Some(host.clone()),
        )
        .unwrap();
        let output = instance
            .evaluate_checked(selected, &args, &control)
            .unwrap();
        assert!(output.errors().is_empty());
        let lists = output
            .values()
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(lists.value_offsets(), &[0, 2, 2]);
        let alias = lists.values().clone();
        drop(output);
        drop(instance);
        assert!(host.outstanding() > 0);
        let rows = alias.as_any().downcast_ref::<StructArray>().unwrap();
        let texts = rows
            .column(1)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(
            texts.iter().collect::<Vec<_>>(),
            [Some("longer than inline"), None]
        );
        drop(alias);
        assert_eq!(host.outstanding(), 0);
        let denied = Arc::new(CountingAllocator::new(0));
        let error =
            ScalarEvaluationInstance::instantiate_with_allocator(kernel, Some(denied.clone()))
                .and_then(|mut instance| {
                    instance
                        .evaluate_checked(selected, &args, &control)
                        .map(drop)
                });
        assert!(matches!(
            error,
            Err(novarocks_functions::KernelFailure::ResourceExhausted)
        ));
        assert_eq!(denied.outstanding(), 0);
    }
}

#[test]
fn endpoints_respect_null_positions_and_trim_checks_before_narrowing() {
    let a = integers([
        Some(vec![None, Some(2)]),
        Some(vec![Some(3), None]),
        Some(vec![]),
        None,
        Some(vec![Some(4)]),
    ]);
    for (name, data, rows) in [
        (
            "array_first",
            vec![None, Some(3), None, None, Some(4)],
            [SqlNull, Value, SqlNull, SqlNull, Value],
        ),
        (
            "array_last",
            vec![Some(2), None, None, None, Some(4)],
            [Value, SqlNull, SqlNull, SqlNull, Value],
        ),
    ] {
        let expected: ArrayRef = Arc::new(Int32Array::from(data));
        check(name, std::slice::from_ref(&a), &expected, &rows);
    }
    check(
        "trim_array",
        &[a, Arc::new(Int64Array::from(vec![2, 0, -1, 2, i64::MAX]))],
        &integers([Some(vec![]), Some(vec![Some(3), None]), None, None, None]),
        &[
            Value,
            Value,
            invalid("size must not be negative: -1"),
            SqlNull,
            invalid("size must not exceed array cardinality 1: 9223372036854775807"),
        ],
    );
}

#[test]
fn array_expansion_counts_positions_and_preserves_empty_windows() {
    let a = integers([
        Some(vec![Some(1), None, Some(1)]),
        Some(vec![]),
        Some(vec![Some(2)]),
        None,
    ]);
    let n: ArrayRef = Arc::new(Int32Array::from(vec![2, 3, 3, 0]));
    let pair = Some(vec![Some(1), None]);
    let reversed = Some(vec![None, Some(1)]);
    let expected = list(
        integers([pair.clone(), Some(vec![Some(1), Some(1)]), reversed.clone()]),
        vec![0, 3, 3, 3, 3],
        Some(vec![true, true, true, false]),
        true,
    );
    check(
        "combinations",
        &[a.clone(), n.clone()],
        &expected,
        &[Value, Value, Value, SqlNull],
    );
    let expected = list(
        integers([pair, reversed, Some(vec![]), Some(vec![Some(2)])]),
        vec![0, 2, 3, 4, 4],
        Some(vec![true, true, true, false]),
        true,
    );
    check(
        "ngrams",
        &[a.clone(), n],
        &expected,
        &[Value, Value, Value, SqlNull],
    );
    let expected = list(
        integers([Some(vec![]), Some(vec![])]),
        vec![0, 1, 1, 1, 2],
        Some(vec![true, false, false, true]),
        true,
    );
    check(
        "combinations",
        &[
            integers((0..4).map(|_| Some(vec![]))),
            Arc::new(Int32Array::from(vec![0, -1, 6, 0])),
        ],
        &expected,
        &[
            Value,
            invalid("combination size must not be negative: -1"),
            invalid("combination size must not exceed 5: 6"),
            Value,
        ],
    );
}

#[test]
fn shuffle_runs_each_selected_row_in_both_instances_and_releases_storage() {
    let row = Some(vec![Some(1), Some(2), None, Some(1)]);
    let input = integers([None, row.clone(), Some(vec![]), row, None]);
    let args = [EvaluatedArgument::Column(&input)];
    let pair = prepare("shuffle", &[ty(&input)]);
    let effects = pair.call_effects();
    assert!(effects.observable_effects.rng_sampling);
    assert_eq!(
        effects.value_stability,
        novarocks_functions::FunctionVolatility::Volatile
    );
    assert_eq!(
        effects.instance_state,
        novarocks_functions::authoring::FunctionInstanceState::ScalarInstance
    );
    for kernel in kernels(&pair) {
        assert!(!kernel.permits_selected_row_reuse());
        assert!(!kernel.supports_scalar_broadcast(0));
        let host = Arc::new(CountingAllocator::new(usize::MAX));
        let mut instance =
            ScalarEvaluationInstance::instantiate_with_allocator(kernel, Some(host.clone()))
                .unwrap();
        for selected in [&[][..], &[0, 2, 4], &[1, 3, 4], &[0, 1, 2, 3, 4]] {
            let selection = Selection::try_sparse(5, selected).unwrap();
            let output = instance
                .evaluate_checked(selection, &args, &EvaluationRecorder::new(false, None))
                .unwrap();
            assert!(output.errors().is_empty());
            let rows = output
                .values()
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap();
            for (i, &source) in selected.iter().enumerate() {
                if source == 0 || source == 4 {
                    assert!(rows.is_null(i));
                    continue;
                }
                let values = rows.value(i);
                let mut got = values
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .iter()
                    .collect::<Vec<_>>();
                got.sort();
                if source == 2 {
                    assert!(got.is_empty());
                } else {
                    assert_eq!(got, [None, Some(1), Some(1), Some(2)]);
                }
            }
        }
        drop(instance);
        assert_eq!(host.outstanding(), 0);
    }

    // The result is always nullable, but it keeps the required items.
    let required: ArrayRef = Arc::new(ListArray::new(
        Arc::new(Field::new("item", DataType::Int32, false)),
        OffsetBuffer::from_lengths([3, 0]),
        Arc::new(Int32Array::from(vec![1, 2, 3])),
        None,
    ));
    let source = FunctionValueType::new(required.data_type().clone(), false);
    for kernel in kernels(&prepare("shuffle", &[source])) {
        let result = kernel.contract().result_type();
        assert!(result.nullable());
        assert_eq!(result.data_type(), required.data_type());
        let host = Arc::new(CountingAllocator::new(usize::MAX));
        let output = ScalarEvaluationInstance::instantiate_with_allocator(kernel, Some(host))
            .unwrap()
            .evaluate_checked(
                Selection::all(2),
                &[EvaluatedArgument::Column(&required)],
                &EvaluationRecorder::new(false, None),
            )
            .unwrap()
            .values()
            .clone();
        assert_eq!(output.null_count(), 0);
    }
}
