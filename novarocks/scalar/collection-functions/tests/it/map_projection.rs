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

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Float32Array, Float64Array, Int32Array, LargeStringArray, ListArray,
    StringViewArray, UInt32Array,
};
use arrow_schema::{DataType, Field};
use novarocks_functions::testkit::checked_evaluation::CheckedScalar;
use novarocks_functions::{
    ConstantPolicy, ConstantPool, DataFailureReason, EvaluatedArgument, FunctionArgument,
    FunctionArgumentType, FunctionIntrinsicRowError, FunctionValueType, KernelFailure,
    ScalarEvaluationInstance, Selection,
    authoring::FunctionNullBehavior,
    testkit::{
        CallBinding, CallCase, CompileRecorder, CountingAllocator, EvaluationRecorder, Injection,
        scalar::ExpectedRow::{RowError, SqlNull, Value},
    },
};
use novarocks_scalar_types::{CompilePhase, ValueLogicalType};

use super::{
    catalogue, kernels,
    map::{check, instance, list, maps},
    prepare,
};

#[test]
fn projections_sort_the_same_positions_and_keep_nullable_values() {
    let valid = Some(vec![true, true, true, false, true]);
    let offsets = [0, 2, 3, 3, 3, 5];
    let input = maps(
        Arc::new(Int32Array::from(vec![2, 1, 3, 4, 1])),
        Arc::new(StringViewArray::from(vec![
            Some("b"),
            None,
            Some("c"),
            Some("d"),
            Some("a"),
        ])),
        &offsets,
        valid.clone(),
        false,
    );
    let keys = list(
        Arc::new(Int32Array::from(vec![1, 2, 3, 1, 4])),
        &offsets,
        valid.clone(),
    );
    let values = list(
        Arc::new(StringViewArray::from(vec![
            None,
            Some("b"),
            Some("c"),
            Some("a"),
            Some("d"),
        ])),
        &offsets,
        valid,
    );
    for (name, expected) in [("map_keys", keys), ("map_values", values)] {
        check(
            name,
            std::slice::from_ref(&input),
            expected,
            &[Value, Value, Value, SqlNull, Value],
        );
    }
}

#[test]
fn projection_freezes_complete_logical_children_and_sorted_input() {
    for (logical, layout) in [
        (ValueLogicalType::Physical, DataType::Int32),
        (ValueLogicalType::LargeInt, DataType::FixedSizeBinary(16)),
        (ValueLogicalType::Json, DataType::LargeBinary),
    ] {
        let item = FunctionValueType::try_with_logical_type(layout, true, logical).unwrap();
        let fields = vec![
            item.with_nullable(false)
                .unwrap()
                .try_to_field("authored-key")
                .unwrap(),
            item.try_to_field("authored-value").unwrap(),
        ];
        let entries = Field::new("authored-entries", DataType::Struct(fields.into()), false);
        let source = FunctionValueType::from_legacy_declared_projection(
            DataType::Map(Arc::new(entries), true),
            true,
        );
        for name in ["map_keys", "map_values"] {
            let pair = prepare(name, std::slice::from_ref(&source));
            assert_eq!(
                pair.bound().selected.argument_types.as_ref(),
                &[FunctionArgumentType::Value(source.clone())]
            );
            assert_eq!(
                pair.call_effects().own_row_error,
                FunctionIntrinsicRowError::MayRaise
            );
            assert_eq!(
                pair.call_effects().null_behavior,
                FunctionNullBehavior::Strict
            );
            for kernel in kernels(&pair) {
                let result = kernel.contract().result_type();
                assert!(result.nullable());
                assert_eq!(result.child_at(0).unwrap(), item);
                assert_eq!(
                    result.data_type(),
                    &DataType::List(Arc::new(Field::new_list_field(
                        item.data_type().clone(),
                        true
                    )))
                );
            }
        }
    }
}

#[test]
fn large_text_keys_are_coerced_only_for_key_projection() {
    let source_keys = LargeStringArray::from(vec!["x", "b", "a"]);
    let projected = StringViewArray::from_iter(source_keys.iter());
    let column = |keys| {
        maps(
            keys,
            Arc::new(Int32Array::from(vec![9, 2, 1])),
            &[0, 0, 1, 3],
            None,
            false,
        )
    };
    let original = column(Arc::new(source_keys));
    let converted = column(Arc::new(projected));
    let arguments = [FunctionArgument::Value {
        value_type: FunctionValueType::new(original.data_type().clone(), false),
        constant: None,
    }];
    for (name, input) in [("map_keys", &converted), ("map_values", &original)] {
        let call = CallCase::scalar(name, catalogue(), CallBinding::User(name), &arguments);
        let bound = call.bind(&CompileRecorder::new(None)).unwrap();
        let target = FunctionValueType::new(input.data_type().clone(), false);
        assert_eq!(
            bound.selected.argument_types.as_ref(),
            &[FunctionArgumentType::Value(target.clone())]
        );
        // The expression test checks the actual implicit cast and TRY. Here
        // exercise both prepared kernels with the selected physical column.
        let pair = prepare(name, &[target]);
        assert_eq!(pair.bound().selected, bound.selected);
        for kernel in kernels(&pair) {
            let mut run = instance(kernel);
            let args = [EvaluatedArgument::Column(input)];
            for selection in [
                Selection::try_sparse(3, &[0, 1]).unwrap(),
                Selection::all(3),
            ] {
                let rows = run
                    .evaluate_checked(selection, &args, &EvaluationRecorder::new(false, None))
                    .unwrap();
                let output = rows.values().as_any().downcast_ref::<ListArray>().unwrap();
                assert!(output.is_valid(0) && output.is_valid(1));
                assert_eq!(output.value_length(0), 0);
                assert_eq!(output.value_length(1), 1);
                if name == "map_keys" {
                    assert!(rows.errors().is_empty());
                    let values = output
                        .values()
                        .as_any()
                        .downcast_ref::<StringViewArray>()
                        .unwrap();
                    let expected = if selection.len() == 2 {
                        vec![Some("x")]
                    } else {
                        vec![Some("x"), Some("a"), Some("b")]
                    };
                    assert_eq!(values.iter().collect::<Vec<_>>(), expected);
                } else {
                    assert_eq!(
                        output.values().to_data(),
                        Int32Array::from(vec![9]).to_data()
                    );
                    if selection.len() == 3 {
                        assert!(output.is_null(2));
                        assert_eq!(rows.errors().len(), 1);
                        assert_eq!(rows.errors()[0].selected_ordinal(), 2);
                        assert_eq!(rows.errors()[0].reason(), DataFailureReason::InvalidValue);
                        assert!(rows.errors()[0].message().contains("LargeUtf8"));
                    } else {
                        assert!(rows.errors().is_empty());
                    }
                }
            }
        }
    }
}

#[test]
fn unsupported_uint32_order_is_demanded_only_for_selected_multi_key_rows() {
    let source = maps(
        Arc::new(UInt32Array::from(vec![5, 1, 2, 7, 8, 9, 10])),
        Arc::new(Int32Array::from(vec![50, 10, 20, 70, 80, 90, 100])),
        &[0, 1, 3, 4, 4, 4, 6, 7],
        Some(vec![true, true, true, true, false, true, true]),
        true,
    );
    let inputs = source.slice(1, 6);
    let ty = FunctionValueType::new(inputs.data_type().clone(), true);
    for (name, expected) in [
        (
            "map_keys",
            Arc::new(UInt32Array::from(vec![7, 10])) as ArrayRef,
        ),
        (
            "map_values",
            Arc::new(Int32Array::from(vec![70, 100])) as ArrayRef,
        ),
    ] {
        let error = RowError {
            reason: DataFailureReason::InvalidValue,
            message: "map key ordered compare unsupported type: UInt32",
            public_diagnostic: None,
        };
        check(
            name,
            std::slice::from_ref(&inputs),
            list(
                expected,
                &[0, 0, 1, 1, 1, 1, 2],
                Some(vec![false, true, true, false, false, true]),
            ),
            &[error.clone(), Value, Value, SqlNull, error, Value],
        );
        for kernel in kernels(&prepare(name, std::slice::from_ref(&ty))) {
            let mut run = instance(kernel);
            let args = [EvaluatedArgument::Column(&inputs)];
            for (selection, errors) in [
                (Selection::try_sparse(6, &[1, 2, 3, 5]).unwrap(), vec![]),
                (Selection::try_sparse(6, &[1, 2, 4, 5]).unwrap(), vec![2]),
                (Selection::try_sparse(6, &[]).unwrap(), vec![]),
            ] {
                let rows = run
                    .evaluate_checked(selection, &args, &EvaluationRecorder::new(false, None))
                    .unwrap();
                assert_eq!(
                    rows.errors()
                        .iter()
                        .map(|e| e.selected_ordinal())
                        .collect::<Vec<_>>(),
                    errors
                );
                if !selection.is_empty() {
                    let output = rows.values().as_any().downcast_ref::<ListArray>().unwrap();
                    assert_eq!(output.value_offsets(), &[0, 1, 1, 1, 2]);
                    assert!(output.is_valid(1) && output.is_null(2));
                }
            }
        }
    }
}

#[test]
fn constant_ordinal_selects_the_real_map_before_order_is_demanded() {
    let input = maps(
        Arc::new(UInt32Array::from(vec![1, 2, 3])),
        Arc::new(Int32Array::from(vec![10, 20, 30])),
        &[0, 2, 3, 3],
        Some(vec![true, true, false]),
        true,
    );
    let ty = FunctionValueType::new(input.data_type().clone(), true);
    let policy = ConstantPolicy {
        max_rows: 1024,
        max_array_nodes: 64,
        max_logical_elements: 65536,
        max_retained_buffer_bytes: 1048576,
        max_type_depth: 64,
        max_type_nodes: 4096,
        max_dictionary_depth: 16,
        max_metadata_bytes: 65536,
        max_library_validation_work: 4194304,
        max_library_validation_bytes: 4194304,
    };
    let pool = ConstantPool::try_new(
        Arc::new(ty.try_to_field("actual").unwrap()),
        ty.clone(),
        input.to_data(),
        policy,
        CompilePhase::Validate,
        &CompileRecorder::new(None),
    )
    .unwrap();
    let selection = Selection::try_sparse(513, &[1, 256, 512]).unwrap();
    for name in ["map_keys", "map_values"] {
        for kernel in kernels(&prepare(name, std::slice::from_ref(&ty))) {
            let mut run = instance(kernel);
            for ordinal in [0, 1, 2] {
                let value = pool.value(ordinal).unwrap();
                let args = [EvaluatedArgument::Constant(&value)];
                let rows = run
                    .evaluate_checked(selection, &args, &EvaluationRecorder::new(false, None))
                    .unwrap();
                assert_eq!(rows.errors().len(), if ordinal == 0 { 3 } else { 0 });
                for (i, error) in rows.errors().iter().enumerate() {
                    assert_eq!(error.selected_ordinal(), i);
                    assert_eq!(error.reason(), DataFailureReason::InvalidValue);
                }
                let output = rows.values().as_any().downcast_ref::<ListArray>().unwrap();
                assert_eq!(output.null_count(), if ordinal == 1 { 0 } else { 3 });
                assert_eq!(output.values().len(), if ordinal == 1 { 3 } else { 0 });
            }
        }
    }
}

#[test]
fn nan_partitions_each_ordered_run_and_values_follow_their_positions() {
    let raw = vec![
        2.,
        f64::NAN,
        1.,
        3.,
        2.,
        f64::NAN,
        5.,
        4.,
        1.,
        -0.,
        -1.,
        1.,
        0.,
        -1.,
    ];
    let single = Float32Array::from_iter_values(raw.iter().map(|key| *key as f32));
    for keys in [
        Arc::new(single) as ArrayRef,
        Arc::new(Float64Array::from(raw)),
    ] {
        let input = maps(
            keys,
            Arc::new(Int32Array::from_iter_values(0..14)),
            &[0, 3, 8, 11, 14],
            None,
            false,
        );
        let expected = list(
            Arc::new(Int32Array::from(vec![
                0, 1, 2, 4, 3, 5, 7, 6, 10, 9, 8, 13, 12, 11,
            ])),
            &[0, 3, 8, 11, 14],
            None,
        );
        check(
            "map_values",
            &[input],
            expected,
            &[Value, Value, Value, Value],
        );
    }
}

#[test]
fn long_reverse_order_is_cancellable_and_allocator_refusal_stays_outer() {
    let input = maps(
        Arc::new(Int32Array::from_iter_values((0..1024).rev())),
        Arc::new(Int32Array::from_iter_values(0..1024)),
        &[0, 1024],
        None,
        false,
    );
    let ty = FunctionValueType::new(input.data_type().clone(), false);
    let args = [EvaluatedArgument::Column(&input)];
    for kernel in kernels(&prepare("map_keys", &[ty])) {
        let host = Arc::new(CountingAllocator::new(usize::MAX));
        let run = |injection| {
            let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
                kernel.clone(),
                Some(host.clone()),
            )
            .unwrap();
            let control = EvaluationRecorder::new(false, injection);
            let result = instance.evaluate_checked(Selection::all(1), &args, &control);
            if result.is_err() {
                assert!(matches!(
                    instance.evaluate(Selection::all(1), &args, &control),
                    Err(KernelFailure::InstanceFailed)
                ));
            }
            (result, control.snapshot())
        };
        let (sorted, trace) = run(None);
        let output = sorted.unwrap();
        assert!(output.errors().is_empty());
        let keys = output
            .values()
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(
            keys.values().to_data(),
            Int32Array::from_iter_values(0..1024).to_data()
        );
        drop(output);
        assert!(trace.events.len() > 1024);
        let position = trace.events.len() / 2;
        let (cancelled, stopped) = run(Some(Injection {
            position,
            cause: KernelFailure::Cancelled,
        }));
        assert!(matches!(cancelled, Err(KernelFailure::Cancelled)));
        assert!(
            stopped.violation.is_none()
                && stopped.matches_prefix(trace.prefix_at(position).unwrap())
        );
        assert_eq!(host.outstanding(), 0);

        let denied = Arc::new(CountingAllocator::new(0));
        let mut instance =
            ScalarEvaluationInstance::instantiate_with_allocator(kernel, Some(denied.clone()))
                .unwrap();
        assert!(matches!(
            instance.evaluate(
                Selection::all(1),
                &args,
                &EvaluationRecorder::new(false, None)
            ),
            Err(KernelFailure::ResourceExhausted)
        ));
        assert_eq!(denied.outstanding(), 0);
    }
}
