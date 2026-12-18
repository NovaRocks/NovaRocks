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

use crate::catalogue::{Collection, Conversion, Value, installed};
use arrow::array::{Array, Decimal128Array, Float64Array};
use novarocks_expression::{
    EvaluationInput,
    testkit::{
        PassThroughCallHost,
        row_errors::{Control, Shape, batch, instance, program},
    },
};
use novarocks_functions::{ScalarInvocationActivation, ScalarInvocationScope, Selection};

#[test]
fn strict_null_and_real_decimal_overflow_remap_to_parent_selected_ordinal() {
    let program = program(crate::catalogue::numeric(), Shape::Single);
    let max38 = 10_i128.pow(38) - 1;
    let input = batch(
        &program,
        vec![Some(123), None, Some(max38), Some(25), Some(15)],
        vec![None; 5],
    );
    let rows = [1, 2, 4];
    let selection = Selection::try_sparse(5, &rows).unwrap();
    let mut evaluator = instance(&program, 0);
    let result = evaluator
        .evaluate(
            EvaluationInput::Batch {
                batch: &input,
                source: None,
            },
            ScalarInvocationScope::new(selection, selection),
            ScalarInvocationActivation::Activated,
            &Control,
            &mut PassThroughCallHost,
        )
        .unwrap();
    let values = result
        .values()
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    assert_eq!(result.selection(), selection);
    assert_eq!(values.len(), 3);
    assert!(values.is_null(0));
    assert!(values.is_null(1));
    assert_eq!(values.value(2), 20);
    assert_eq!(result.errors().len(), 1);
    assert_eq!(result.errors()[0].selected_ordinal(), 1);
    assert!(result.errors()[0].message().contains("overflow"));
    // Row errors do not poison a successful evaluator instance.
    let clean = batch(&program, vec![Some(25)], vec![None]);
    let next = evaluator
        .evaluate(
            EvaluationInput::Batch {
                batch: &clean,
                source: None,
            },
            ScalarInvocationScope::new(Selection::all(1), Selection::all(1)),
            ScalarInvocationActivation::Activated,
            &Control,
            &mut PassThroughCallHost,
        )
        .unwrap();
    assert!(next.errors().is_empty());
}

#[test]
fn nested_round_keeps_required_child_error_and_successful_null_distinct() {
    let program = program(crate::catalogue::numeric(), Shape::Nested);
    let input = batch(
        &program,
        vec![Some(15), None, Some(10_i128.pow(38) - 1), Some(25)],
        vec![None; 4],
    );
    let rows = [1, 2, 3];
    let result = instance(&program, 0)
        .evaluate(
            EvaluationInput::Batch {
                batch: &input,
                source: None,
            },
            {
                let selection = Selection::try_sparse(4, &rows).unwrap();
                ScalarInvocationScope::new(selection, selection)
            },
            ScalarInvocationActivation::Activated,
            &Control,
            &mut PassThroughCallHost,
        )
        .unwrap();
    let values = result
        .values()
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    assert!(values.is_null(0));
    assert!(values.is_null(1));
    assert_eq!(values.value(2), 30);
    assert_eq!(result.errors().len(), 1);
    assert_eq!(result.errors()[0].selected_ordinal(), 1);
}

#[test]
fn eager_rng_child_keeps_row_errors_when_parent_strict_digits_are_null() {
    let program = program(crate::catalogue::numeric(), Shape::ObservableSibling);
    let mut parent = instance(&program, 0);
    let mut reference = instance(&program, 1);
    let null_digits = batch(&program, vec![Some(1), Some(-1)], vec![None; 2]);
    let skipped = parent
        .evaluate(
            EvaluationInput::Batch {
                batch: &null_digits,
                source: None,
            },
            ScalarInvocationScope::new(Selection::all(2), Selection::all(2)),
            ScalarInvocationActivation::Activated,
            &Control,
            &mut PassThroughCallHost,
        )
        .unwrap();
    assert_eq!(skipped.values().null_count(), 2);
    assert_eq!(skipped.errors().len(), 1);
    assert_eq!(skipped.errors()[0].selected_ordinal(), 1);
    let next = batch(&program, vec![Some(1)], vec![Some(15)]);
    let actual = parent
        .evaluate(
            EvaluationInput::Batch {
                batch: &next,
                source: None,
            },
            ScalarInvocationScope::new(Selection::all(1), Selection::all(1)),
            ScalarInvocationActivation::Activated,
            &Control,
            &mut PassThroughCallHost,
        )
        .unwrap();
    let reference = reference
        .evaluate(
            EvaluationInput::Batch {
                batch: &next,
                source: None,
            },
            ScalarInvocationScope::new(Selection::all(1), Selection::all(1)),
            ScalarInvocationActivation::Activated,
            &Control,
            &mut PassThroughCallHost,
        )
        .unwrap();
    let source = reference
        .values()
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap()
        .value(0);
    assert_eq!(source, 0.0);
    assert_eq!(
        actual
            .values()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(0)
            .to_bits(),
        0.0_f64.to_bits()
    );
    assert!(actual.errors().is_empty());
}
#[test]
fn map_projection_compares_large_text_keys_only_when_needed() {
    use super::expression_text::{batch, column, compile, context, evaluate};
    use arrow::{
        array::{
            ArrayRef, Int32Array, LargeStringArray, ListArray, MapArray, StringViewArray,
            StructArray,
        },
        buffer::OffsetBuffer,
        datatypes::{DataType, Field},
    };
    use novarocks_expression_types::ExprKind;
    use std::sync::Arc;
    let entries = StructArray::from(vec![
        (
            Arc::new(Field::new("key", DataType::LargeUtf8, false)),
            Arc::new(LargeStringArray::from(vec!["x", "b", "a"])) as ArrayRef,
        ),
        (
            Arc::new(Field::new("value", DataType::Int32, true)),
            Arc::new(Int32Array::from(vec![9, 2, 1])) as ArrayRef,
        ),
    ]);
    let maps = Arc::new(MapArray::new(
        Arc::new(Field::new("entries", entries.data_type().clone(), false)),
        OffsetBuffer::new(vec![0, 0, 1, 3].into()),
        entries,
        None,
        false,
    ));
    let functions = installed(&[&Collection, &Value, &Conversion]);
    let parameters = novarocks_scalar_types::SemanticParameters::default();
    let context = context(&functions, &parameters);
    let columns = [column("m", 1, maps.data_type().clone(), false)];
    for sql in ["map_keys(m)", "map_values(m)", "TRY(map_values(m))"] {
        let typed = compile(sql, &columns, &context);
        let definitions = typed.unit().definitions();
        let cast_targets = definitions
            .iter()
            .filter_map(|node| match &node.kind {
                ExprKind::Cast {
                    target, cast_mode, ..
                } => {
                    assert_eq!(*cast_mode, novarocks_scalar_types::TrinoCastMode::Implicit);
                    Some(target)
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        if sql == "map_keys(m)" {
            let [DataType::Map(entries, false)] = cast_targets.as_slice() else {
                panic!("only map_keys converts its projected child")
            };
            let DataType::Struct(fields) = entries.data_type() else {
                panic!("map entries")
            };
            assert_eq!(fields[0].data_type(), &DataType::Utf8View);
            assert_eq!(fields[1].data_type(), &DataType::Int32);
        } else {
            assert!(cast_targets.is_empty());
        }
        for count in [2, 3] {
            let data = batch(&columns, vec![Arc::new(maps.slice(0, count))]);
            let result = evaluate(&typed, &data).batch;
            let lists = result.values.as_any().downcast_ref::<ListArray>().unwrap();
            assert_eq!(lists.value_length(0), 0);
            assert!(lists.is_valid(0));
            assert_eq!(lists.value_length(1), 1);
            if sql == "map_keys(m)" {
                let keys = lists
                    .values()
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap();
                assert_eq!(keys.value(0), "x");
                if count == 3 {
                    assert_eq!([keys.value(1), keys.value(2)], ["a", "b"]);
                }
            } else {
                assert_eq!(
                    lists
                        .values()
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap()
                        .value(0),
                    9
                );
                if count == 3 {
                    assert!(lists.is_null(2));
                }
            }
            // TRY does not catch an unsupported key layout (InvalidValue).
            if count == 3 && sql != "map_keys(m)" {
                assert_eq!(result.errors.len(), 1);
                assert_eq!(result.errors[0].selected_ordinal(), 2);
                assert_eq!(
                    result.errors[0].reason(),
                    novarocks_functions::DataFailureReason::InvalidValue
                );
                assert!(result.errors[0].message().contains("LargeUtf8"));
            } else {
                assert!(result.errors.is_empty());
            }
        }
    }
}

#[test]
fn beta_errors_keep_selected_ordinals_and_try_preserves_later_success() {
    use super::expression_text::{batch, column, compile, context};
    use crate::catalogue::Numeric;
    use arrow::datatypes::DataType;
    use novarocks_expression::{
        CompiledExpressionInstance, ExprEvaluationFailure, ScopeLayouts,
        testkit::{CallbackControl, HarnessControl, compile_fixture_unit},
    };
    use novarocks_expression_types::RootOrdinal;
    use novarocks_function_types::kernel_failure::INVALID_FUNCTION_ARGUMENT;
    use novarocks_functions::{DataFailureReason, KernelFailure};
    use std::sync::Arc;

    let functions = installed(&[&Numeric, &Value]);
    let parameters = novarocks_scalar_types::SemanticParameters::default();
    let ctx = context(&functions, &parameters);
    let columns = [column("p", 0, DataType::Float64, false)];
    let input = batch(
        &columns,
        vec![Arc::new(Float64Array::from(vec![0., -1., 0., 0.5, 0., 1.]))],
    );
    let clean = batch(
        &columns,
        vec![Arc::new(Float64Array::from(vec![0., 1., 0., 0., 0., 1.]))],
    );
    let selection = Selection::try_sparse(6, &[1, 3, 5]).unwrap();
    for (sql, guarded) in [
        ("beta_cdf(infinity(), 1e0, p)", false),
        ("TRY(beta_cdf(infinity(), 1e0, p))", true),
    ] {
        let typed = compile(sql, &columns, &ctx);
        let program = compile_fixture_unit(
            typed.unit(),
            typed.environment(),
            ScopeLayouts {
                ports: std::slice::from_ref(typed.layout().unwrap()),
                all_ports: None,
            },
            ctx.constant_policy,
            &functions,
        );
        let create = || {
            CompiledExpressionInstance::try_new(
                Arc::clone(&program),
                RootOrdinal::new(0),
                &HarnessControl,
            )
            .unwrap()
        };
        let mut evaluator = create();
        let scope = || ScalarInvocationScope::new(selection, selection);
        for (batch, expected) in [
            (&input, [None, None, Some(1.)]),
            (&clean, [Some(1.), Some(0.), Some(1.)]),
        ] {
            let output = evaluator
                .evaluate(
                    EvaluationInput::Batch {
                        batch,
                        source: None,
                    },
                    scope(),
                    ScalarInvocationActivation::Activated,
                    &Control,
                    &mut PassThroughCallHost,
                )
                .unwrap();
            let values = output
                .values()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            assert_eq!(values.iter().collect::<Vec<_>>(), expected);
            if !guarded && expected[0].is_none() {
                assert_eq!(output.errors().len(), 2);
                for (i, err) in output.errors().iter().enumerate() {
                    assert_eq!(err.selected_ordinal(), i);
                    assert_eq!(
                        err.reason(),
                        DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT)
                    );
                }
                assert!(output.errors()[0].message().contains("between"));
                assert!(output.errors()[1].message().contains("finite"));
            } else {
                assert!(output.errors().is_empty());
            }
        }
        if guarded {
            for cause in [KernelFailure::Cancelled, KernelFailure::ResourceExhausted] {
                let control = CallbackControl::new(cause.clone(), 1);
                assert!(
                    matches!(create().evaluate(EvaluationInput::Batch{batch:&input,source:None},scope(),ScalarInvocationActivation::Activated,&control,&mut PassThroughCallHost),Err(ExprEvaluationFailure::Kernel(actual)) if actual==cause)
                );
            }
        }
    }
}

#[test]
fn vector_errors_are_local_to_selected_rows_and_reused_instances() {
    use super::expression_text::{batch, column, compile, context};
    use crate::catalogue::Numeric;
    use arrow::{array::ListArray, datatypes::Float64Type};
    use novarocks_expression::{
        CompiledExpressionInstance, ScopeLayouts,
        testkit::{HarnessControl, compile_fixture_unit},
    };
    use novarocks_expression_types::RootOrdinal;
    use novarocks_function_types::kernel_failure::INVALID_FUNCTION_ARGUMENT;
    use novarocks_functions::DataFailureReason;
    use std::sync::Arc;

    let functions = installed(&[&Numeric, &Collection, &Conversion, &Value]);
    let parameters = novarocks_scalar_types::SemanticParameters::default();
    let ctx = context(&functions, &parameters);
    let list = |rows| Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>(rows));
    let left = list(vec![Some(vec![Some(2.)]); 6]);
    let mut rows = vec![Some(vec![Some(3.)]); 6];
    rows[3] = Some(vec![None, Some(1.)]);
    rows[5] = Some(vec![Some(-3.)]);
    let right = list(rows);
    let columns = [
        column("a", 0, left.data_type().clone(), false),
        column("b", 1, right.data_type().clone(), false),
    ];
    let input = batch(&columns, vec![left, right]);
    for (name, first, last) in [("dot_product", 6., -6.), ("cosine_distance", 0., 2.)] {
        let call = format!("{name}(a,b)");
        for (sql, guarded) in [(&call, false), (&format!("TRY({call})"), true)] {
            let typed = compile(sql, &columns, &ctx);
            let program = compile_fixture_unit(
                typed.unit(),
                typed.environment(),
                ScopeLayouts {
                    ports: std::slice::from_ref(typed.layout().unwrap()),
                    all_ports: None,
                },
                ctx.constant_policy,
                &functions,
            );
            let mut evaluator =
                CompiledExpressionInstance::try_new(program, RootOrdinal::new(0), &HarnessControl)
                    .unwrap();
            for indices in [&[1, 3, 5][..], &[1, 5][..]] {
                let selection = Selection::try_sparse(6, indices).unwrap();
                let output = evaluator
                    .evaluate(
                        EvaluationInput::Batch {
                            batch: &input,
                            source: None,
                        },
                        ScalarInvocationScope::new(selection, selection),
                        ScalarInvocationActivation::Activated,
                        &Control,
                        &mut PassThroughCallHost,
                    )
                    .unwrap();
                let values = output
                    .values()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                let includes_error = indices.contains(&3);
                let expected = if includes_error {
                    vec![Some(first), None, Some(last)]
                } else {
                    vec![Some(first), Some(last)]
                };
                assert_eq!(values.iter().collect::<Vec<_>>(), expected);
                if includes_error && !guarded {
                    assert_eq!(output.errors().len(), 1);
                    let err = &output.errors()[0];
                    assert_eq!(err.selected_ordinal(), 1);
                    assert_eq!(
                        err.reason(),
                        DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT)
                    );
                    assert!(err.message().contains("same length"));
                } else {
                    assert!(output.errors().is_empty());
                }
            }
        }
    }
}

#[test]
fn try_keeps_array_union_host_refusal_outside_the_row_scope() {
    use super::expression_text::{batch, column, compile, context};
    use arrow::{array::ListArray, datatypes::Int64Type};
    use novarocks_expression::{
        CompiledExpressionInstance, ExprEvaluationFailure, ScopeLayouts,
        testkit::{CountingAllocator, HarnessControl, compile_fixture_unit},
    };
    use novarocks_expression_types::RootOrdinal;
    use novarocks_functions::KernelFailure;
    use std::sync::Arc;

    let functions = installed(&[&Collection, &Value, &Conversion]);
    let parameters = novarocks_scalar_types::SemanticParameters::default();
    let ctx = context(&functions, &parameters);
    let arrays = ListArray::from_iter_primitive::<Int64Type, _, _>([
        Some(vec![Some(1)]),
        Some((0..8192).map(Some).collect()),
    ]);
    let columns = [column("a", 0, arrays.data_type().clone(), false)];
    let input = batch(&columns, vec![Arc::new(arrays)]);
    let typed = compile("TRY(array_union(a,a))", &columns, &ctx);
    let program = compile_fixture_unit(
        typed.unit(),
        typed.environment(),
        ScopeLayouts {
            ports: std::slice::from_ref(typed.layout().unwrap()),
            all_ports: None,
        },
        ctx.constant_policy,
        &functions,
    );
    let host = Arc::new(CountingAllocator::new(16384));
    let mut evaluator = CompiledExpressionInstance::try_new_with_allocator(
        program,
        RootOrdinal::new(0),
        &HarnessControl,
        Some(host.clone()),
    )
    .unwrap();
    for rows in [&[0][..], &[1][..]] {
        let selected = Selection::try_sparse(2, rows).unwrap();
        let result = evaluator.evaluate(
            EvaluationInput::Batch {
                batch: &input,
                source: None,
            },
            ScalarInvocationScope::new(selected, selected),
            ScalarInvocationActivation::Activated,
            &HarnessControl,
            &mut PassThroughCallHost,
        );
        if rows[0] == 0 {
            assert!(result.unwrap().errors().is_empty())
        } else {
            assert!(matches!(
                result,
                Err(ExprEvaluationFailure::Kernel(
                    KernelFailure::ResourceExhausted
                ))
            ))
        }
    }
    drop(evaluator);
    assert_eq!(host.outstanding(), 0);
}
