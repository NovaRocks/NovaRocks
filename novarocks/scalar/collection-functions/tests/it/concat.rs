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
    Array, ArrayRef, Int32Array, LargeListArray, LargeStringArray, ListArray, StringArray,
    StringViewArray,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field};
use novarocks_failure_types::{
    FailureClass, FailureProjection, RepresentationBoundary,
    kernel_reason::INVALID_FUNCTION_ARGUMENT,
};
use novarocks_functions::testkit::checked_evaluation::CheckedScalar;
use novarocks_functions::{
    DataFailureReason, EvaluatedArgument, FunctionArgumentType,
    FunctionIntrinsicRowError::{self, MayRaise, NoRowError},
    FunctionResultType, KernelFailure, ScalarEvaluationInstance, Selection,
    authoring::{ArgumentControl, FunctionNullBehavior},
    selected_copy::{ExtendSegment, preflight_extend_multi},
    testkit::{
        CallBinding, CallCase, CompileRecorder, CountingAllocator, EvaluationRecorder,
        scalar::{
            ExpectedRow::{self, SqlNull, Value},
            ScalarCase, check_scalar,
        },
    },
};
use std::sync::Arc;

use super::{
    catalogue, kernels,
    map::list,
    prepare,
    structure::{argument, integers, invalid, ty},
};

fn check(
    name: &str,
    signature: &str,
    inputs: &[ArrayRef],
    expected: ArrayRef,
    rows: &[ExpectedRow<'_>],
    error: FunctionIntrinsicRowError,
) {
    let args = inputs.iter().map(|v| argument(ty(v))).collect::<Vec<_>>();
    let call = CallCase::scalar(name, catalogue(), CallBinding::User(name), &args);
    let input = inputs
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    let result = ty(&expected);
    let mut case = ScalarCase::new(call, rows.len(), &input, &result, Some(&expected), rows);
    let sources = (0..inputs.len()).map(|i| (i, 0)).collect::<Vec<_>>();
    case.broadcast_sources = &sources;
    let report = check_scalar(&case).unwrap();
    assert!(report.skipped.is_empty());
    let selected = catalogue()
        .public_function_overloads()
        .find(|v| v.name == name && v.argument_types == signature)
        .unwrap();
    assert_eq!(&report.pair.bound().selected.overload, selected.overload_id);
    let effects = report.pair.call_effects();
    assert_eq!(effects.null_behavior, FunctionNullBehavior::Strict);
    assert_eq!(effects.argument_control, ArgumentControl::OrderedNull);
    assert_eq!(effects.own_row_error, error);
    for kernel in kernels(&report.pair) {
        assert!(kernel.permits_selected_row_reuse());
        for i in 0..inputs.len() {
            assert!(kernel.supports_scalar_broadcast(i));
        }
        assert!(!kernel.supports_scalar_broadcast(inputs.len()));
    }
}

#[test]
fn concat_binds_list_prepend_and_append_by_their_selected_arguments() {
    let array = integers([
        Some(vec![Some(1)]),
        Some(vec![None]),
        None,
        Some(vec![]),
        Some(vec![None, Some(2)]),
    ]);
    let item: ArrayRef = Arc::new(Int32Array::from(vec![
        Some(9),
        None,
        Some(10),
        Some(3),
        Some(4),
    ]));
    for (signature, source, first, last) in [
        (
            "array(T), T",
            [array.clone(), item.clone()],
            vec![Some(1), Some(9)],
            vec![None, Some(2), Some(4)],
        ),
        (
            "T, array(T)",
            [item, array.clone()],
            vec![Some(9), Some(1)],
            vec![Some(4), None, Some(2)],
        ),
    ] {
        check(
            "concat",
            signature,
            &source,
            integers([Some(first), None, None, Some(vec![Some(3)]), Some(last)]),
            &[Value, SqlNull, SqlNull, Value, Value],
            NoRowError,
        );
    }
    check(
        "concat",
        "array(T), array(T)...",
        &[array.clone(), array.clone()],
        integers([
            Some(vec![Some(1), Some(1)]),
            Some(vec![None, None]),
            None,
            Some(vec![]),
            Some(vec![None, Some(2), None, Some(2)]),
        ]),
        &[Value, Value, SqlNull, Value, Value],
        NoRowError,
    );
    let unary = invalid("There must be two or more arguments to concat");
    check(
        "concat",
        "array(T), array(T)...",
        &[array],
        integers([None, None, None, None, None]),
        &[unary.clone(), unary.clone(), SqlNull, unary.clone(), unary],
        MayRaise,
    );
}

fn large(values: ArrayRef, offsets: &[i64]) -> ArrayRef {
    Arc::new(LargeListArray::new(
        Arc::new(Field::new_list_field(values.data_type().clone(), true)),
        OffsetBuffer::new(offsets.to_vec().into()),
        values,
        None,
    ))
}

#[test]
fn mixed_offsets_bind_both_orders_and_replay_on_the_exact_large_view_ports() {
    let a = StringArray::from(vec!["a", "c"]);
    let b = LargeStringArray::from(vec!["b", "d"]);
    let narrow = list(Arc::new(a.clone()), &[0, 1, 1, 2], None);
    let wide = large(Arc::new(b.clone()), &[0, 1, 2, 2]);
    let a = large(Arc::new(StringViewArray::from(&a)), &[0, 1, 1, 2]);
    let b = large(Arc::new(StringViewArray::from(&b)), &[0, 1, 2, 2]);
    for (raw, values, expected) in [
        ([&narrow, &wide], [&a, &b], ["a", "b", "d", "c"]),
        ([&wide, &narrow], [&b, &a], ["b", "a", "d", "c"]),
    ] {
        let args = raw.map(|v| argument(ty(v)));
        let control = CompileRecorder::new(None);
        let initial = CallCase::scalar("concat", catalogue(), CallBinding::User("concat"), &args);
        let original = initial.bind(&control).unwrap();
        let target = ty(&a);
        assert_eq!(
            target.data_type(),
            &DataType::LargeList(Arc::new(Field::new_list_field(DataType::Utf8View, true)))
        );
        for selected in original.selected.argument_types.iter() {
            assert_eq!(selected, &FunctionArgumentType::Value(target.clone()));
        }
        assert_eq!(
            original.selected.result_type,
            FunctionResultType::Scalar(target.clone())
        );
        let converted = values.map(|v| argument(ty(v)));
        let exact = CallCase::scalar(
            "concat",
            catalogue(),
            CallBinding::Exact {
                function: &original.function_id,
                overload: &original.selected.overload,
            },
            &converted,
        );
        let mut bound = exact.bind(&control).unwrap();
        assert_eq!(bound.selected, original.selected);
        let pair = prepare("concat", &[target.clone(), target]);
        assert_eq!(pair.bound().selected, original.selected);
        let runtime = values.map(EvaluatedArgument::Column);
        for kernel in kernels(&pair) {
            let host = Arc::new(CountingAllocator::new(usize::MAX));
            let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
                kernel.clone(),
                Some(host.clone()),
            )
            .unwrap();
            let output = instance
                .evaluate_checked(
                    Selection::all(3),
                    &runtime,
                    &EvaluationRecorder::new(false, None),
                )
                .unwrap();
            assert!(output.errors().is_empty());
            let list = output
                .values()
                .as_any()
                .downcast_ref::<LargeListArray>()
                .unwrap();
            assert_eq!(list.value_offsets(), &[0, 2, 3, 4]);
            let texts = list
                .values()
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            assert_eq!(texts.iter().collect::<Vec<_>>(), expected.map(Some));
            drop(output);
            drop(instance);
            assert_eq!(host.outstanding(), 0);
            let denied = Arc::new(CountingAllocator::new(0));
            let result =
                ScalarEvaluationInstance::instantiate_with_allocator(kernel, Some(denied.clone()))
                    .and_then(|mut instance| {
                        instance
                            .evaluate_checked(
                                Selection::all(3),
                                &runtime,
                                &EvaluationRecorder::new(false, None),
                            )
                            .map(drop)
                    });
            assert!(matches!(result, Err(KernelFailure::ResourceExhausted)));
            assert_eq!(denied.outstanding(), 0);
        }
        Arc::make_mut(&mut bound.selected).result_type = FunctionResultType::Scalar(ty(&narrow));
        assert!(
            exact
                .prepare_frozen(&bound, pair.call_effects(), &control)
                .is_err()
        );
    }
}

fn texts(items: Vec<Option<&str>>) -> ArrayRef {
    Arc::new(StringViewArray::from(items))
}

#[test]
fn concat_ws_is_strict_on_both_roots_and_skips_only_null_items() {
    let items = list(
        texts(vec![
            Some("a"),
            None,
            Some(""),
            Some("b"),
            None,
            Some("ignored"),
            Some("x"),
            Some(""),
            Some(""),
        ]),
        &[0, 4, 5, 5, 6, 7, 9],
        Some(vec![true, true, true, false, true, true]),
    );
    let separators = texts(vec![
        Some(","),
        Some(","),
        Some(","),
        Some(","),
        None,
        Some("※"),
    ]);
    check(
        "concat_ws",
        "varchar, array(varchar)",
        &[separators, items],
        texts(vec![
            Some("a,,b"),
            Some(""),
            Some(""),
            None,
            None,
            Some("※"),
        ]),
        &[Value, Value, Value, SqlNull, SqlNull, Value],
        MayRaise,
    );
}

#[test]
fn concat_ws_only_funds_successful_payloads_and_counts_emitted_separators() {
    let excess = "x".repeat(1_048_577);
    let exact = &excess[..1_048_576];
    let items = list(
        texts(vec![
            Some(""),
            None,
            Some(""),
            Some(""),
            None,
            Some(""),
            Some(""),
            None,
            Some(""),
            None,
            Some(""),
        ]),
        &[0, 3, 6, 8, 11, 11],
        Some(vec![true, true, true, true, false]),
    );
    let separators = texts(vec![
        Some(exact),
        Some(&excess),
        Some(&excess),
        None,
        Some(&excess),
    ]);
    let pair = prepare("concat_ws", &[ty(&separators), ty(&items)]);
    let args = [
        EvaluatedArgument::Column(&separators),
        EvaluatedArgument::Column(&items),
    ];
    for kernel in kernels(&pair) {
        for (rows, valid) in [(&[0, 1, 2, 3, 4][..], true), (&[1, 2, 3, 4][..], false)] {
            let host = Arc::new(CountingAllocator::new(usize::MAX));
            let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
                kernel.clone(),
                Some(host.clone()),
            )
            .unwrap();
            let output = instance
                .evaluate_checked(
                    Selection::try_sparse(5, rows).unwrap(),
                    &args,
                    &EvaluationRecorder::new(false, None),
                )
                .unwrap();
            let bad = usize::from(valid);
            assert_eq!(output.errors().len(), 1);
            assert_eq!(output.errors()[0].selected_ordinal(), bad);
            assert_eq!(
                output.errors()[0].reason(),
                DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT)
            );
            assert_eq!(
                output.errors()[0].message(),
                "Concatenated string is too large"
            );
            let values = output
                .values()
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            if valid {
                assert_eq!(values.value(0), exact);
                assert_eq!(
                    values.data_buffers().iter().map(|v| v.len()).sum::<usize>(),
                    exact.len()
                );
            } else {
                assert!(values.data_buffers().is_empty());
                assert!(host.reservation_totals().0 < exact.len());
            }
            assert_eq!(
                values.iter().skip(bad).collect::<Vec<_>>(),
                [None, Some(""), None, None]
            );
            drop(output);
            drop(instance);
            assert_eq!(host.outstanding(), 0);
        }
    }
}

#[test]
fn collection_functions_concat_preflights_the_shared_utf8_child_layout() {
    // One independently allocated 32 MiB child buffer supplies all 64 arrays.
    // Its logical output is one byte beyond the Utf8 format without allocating it.
    let width = 1 << 20;
    let slots = 32;
    let child_offsets = (0..=slots).map(|index| width * index).collect::<Vec<_>>();
    let child = StringArray::try_new(
        OffsetBuffer::new(child_offsets.into()),
        vec![b'x'; (width * slots) as usize].into(),
        None,
    )
    .unwrap();
    // A fixed offset destination still rejects the original physical copy.
    let failure = preflight_extend_multi(
        &[&child],
        &[ExtendSegment {
            source: 0,
            start: 0,
            len: slots as usize,
            repeats: 64,
            nulls: 0,
        }],
        0,
        |_| Ok(()),
    )
    .unwrap_err()
    .into_kernel()
    .failure_fact();
    assert_eq!(failure.class(), FailureClass::Representation);
    assert_eq!(failure.reason().code(), 259);
    let shape = failure.representation().unwrap();
    assert_eq!(shape.boundary, RepresentationBoundary::SingleOutput);
    assert_eq!(shape.layout.code.get(), 44);
    assert_eq!(shape.required, Some(2_147_483_648));
    assert_eq!(shape.extent_limit, Some(2_147_483_647));
    assert_eq!(shape.representable_prefix, None);

    let source = list(Arc::new(StringViewArray::from(&child)), &[0, slots], None);
    let pair = prepare("concat", &vec![ty(&source); 64]);
    let args = vec![EvaluatedArgument::Column(&source); 64];
    for kernel in kernels(&pair) {
        let host = Arc::new(CountingAllocator::new(usize::MAX));
        let mut instance =
            ScalarEvaluationInstance::instantiate_with_allocator(kernel, Some(host.clone()))
                .unwrap();
        let output = instance
            .evaluate_checked(
                Selection::all(1),
                &args,
                &EvaluationRecorder::new(false, None),
            )
            .unwrap();
        assert!(output.errors().is_empty());
        let list = output
            .values()
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        let values = list
            .values()
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(values.len(), 2048);
        assert_eq!(values.value(2047).len(), width as usize);
        assert_eq!(
            values.value(0).as_ptr(),
            values.value(slots as usize).as_ptr()
        );
        drop(output);
        drop(instance);
        assert_eq!(host.outstanding(), 0);
    }
}
