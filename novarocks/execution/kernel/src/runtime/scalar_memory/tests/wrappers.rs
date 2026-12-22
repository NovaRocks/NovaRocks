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

use super::*;
use novarocks_expression::testkit::call_scalar;
use novarocks_functions::{
    EvaluatedArgument, ScalarEvaluationInstance, ScalarResourceError, SelectedValues, Selection,
};
use std::sync::Arc;

type CallFailure = novarocks_expression::ScalarCallFailure<Infallible>;

fn actual_shift(name: &str, source: arrow::datatypes::DataType) -> ScalarEvaluationInstance {
    use novarocks_scalar_types::FunctionValueType;
    actual_scalar(
        name,
        &[
            FunctionValueType::new(source, true),
            FunctionValueType::new(arrow::datatypes::DataType::Int32, true),
        ],
    )
}

fn actual_scalar(
    name: &str,
    sources: &[novarocks_scalar_types::FunctionValueType],
) -> ScalarEvaluationInstance {
    let novarocks_functions::PreparedPureKernel::Scalar(prepared) = actual_prepared(name, sources)
    else {
        panic!("actual ScalarV1 owner");
    };
    ScalarEvaluationInstance::instantiate(prepared).unwrap()
}

fn actual_prepared(
    name: &str,
    sources: &[novarocks_scalar_types::FunctionValueType],
) -> novarocks_functions::PreparedPureKernel {
    use novarocks_functions::{
        CallArgumentUses, CallEffectInput, FunctionArgument, FunctionBindingRequest, FunctionKind,
        PureCallPreparation, ScopedExpressionEffects,
    };
    use novarocks_scalar_types::{
        CallProofScope, DecimalOverflowPolicy, EvaluationDemand, EvaluationRegionId,
        ExpressionEffectContext, ExpressionUseId, SemanticParameters,
    };
    let catalog =
        &crate::test_catalogue::metadata(&[&novarocks_numeric_functions::NumericFunctions]);
    let arguments = sources
        .iter()
        .cloned()
        .map(|ty| FunctionArgument::Value {
            value_type: ty,
            constant: None,
        })
        .collect::<Vec<_>>();
    let request = FunctionBindingRequest {
        expected_result_type: None,
        arguments: &arguments,
        logical_argument_count: arguments.len(),
    };
    let compile = &crate::exec::expr::test_support::HarnessControl;
    let bound = catalog
        .resolve_bound_user(name, FunctionKind::Scalar, request, compile)
        .unwrap();
    let selected = Arc::new(bound.selected);
    let uses = (0..arguments.len())
        .map(|index| Some(ExpressionUseId::new(index as u32 + 1)))
        .collect::<Vec<_>>();
    let context = ExpressionEffectContext {
        use_id: ExpressionUseId::new(3),
        region: EvaluationRegionId::new(1),
        demand: EvaluationDemand::Value,
    };
    let parameters = SemanticParameters::try_new([]).unwrap();
    let prepared = catalog
        .prepare_fresh_selected(
            CallEffectInput {
                context: context.into(),
                argument_uses: CallArgumentUses::SelectedChannels(&uses),
                function_id: &bound.function_id,
                kind: FunctionKind::Scalar,
                selected: &selected,
                request,
                environment: &[],
                parameters: &parameters,
                decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
                proof_scope: CallProofScope::Unconditional,
            },
            selected.clone(),
            PureCallPreparation::Scalar {
                arguments: ScopedExpressionEffects::pure_value(context),
            },
            compile,
        )
        .unwrap();
    prepared.into_prepared()
}

#[test]
fn runtime_scalar_memory_actual_three_sources_use_same_wrapper_arguments_and_empty_path() {
    use arrow::{
        array::{Array, ArrayRef, Int32Array, Int64Array},
        datatypes::DataType,
    };
    for name in [
        "bitwise_left_shift",
        "bitwise_right_shift_arithmetic",
        "bitwise_right_shift",
    ] {
        for rows in [0, 3] {
            let binding = bound();
            let control = control(Some(&binding), Arc::default());
            let mut instance = actual_shift(name, DataType::Int64);
            let values: ArrayRef =
                Arc::new(Int64Array::from(vec![Some(7), None, Some(-1)]).slice(0, rows));
            let counts: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 1]).slice(0, rows));
            let arguments = [
                EvaluatedArgument::Column(&values),
                EvaluatedArgument::Column(&counts),
            ];
            let selection = Selection::all(rows);
            let facts = instance
                .invocation_resource_profile()
                .unwrap()
                .requests_for(selection, &arguments)
                .unwrap();
            assert_eq!(facts.requests(), if rows == 0 { 4 } else { 6 });

            let selected = call_scalar(
                &mut RuntimeScalarMemoryScope::new(&control),
                &mut instance,
                selection,
                &arguments,
                &control,
            )
            .unwrap();
            assert_eq!(selected.values().len(), rows);
            assert_eq!(selected.values().data_type(), &DataType::Int64);
            assert_eq!(selected.values().null_count(), usize::from(rows != 0));
        }
    }
}

#[test]
fn runtime_scalar_memory_positive_source_errors_never_become_uncovered_or_latch_instance() {
    use arrow::{
        array::{ArrayRef, Int32Array, Int64Array},
        datatypes::DataType,
    };
    let binding = bound();
    let control = control(Some(&binding), Arc::default());
    let mut instance = actual_shift("bitwise_left_shift", DataType::Int64);
    let values: ArrayRef = Arc::new(Int32Array::from(vec![7]));
    let counts: ArrayRef = Arc::new(Int32Array::from(vec![1]));
    let wrong = [
        EvaluatedArgument::Column(&values),
        EvaluatedArgument::Column(&counts),
    ];

    let result = call_scalar(
        &mut RuntimeScalarMemoryScope::new(&control),
        &mut instance,
        Selection::all(1),
        &wrong,
        &control,
    );
    assert!(matches!(
        result,
        Err(CallFailure::Source(ScalarResourceError::Invariant(_)))
    ));
    assert_eq!(
        binding.memory_context().query().outstanding_growth_bytes(),
        0
    );
    let result = call_scalar(
        &mut RuntimeScalarMemoryScope::new(&control),
        &mut instance,
        Selection::all(usize::MAX),
        &[],
        &control,
    );
    assert!(matches!(
        result,
        Err(CallFailure::Source(ScalarResourceError::Arithmetic))
    ));
    // Host pre-body refusal leaves the scalar instance uncalled. The enclosing
    // compiled root must own its failed latch when the actual route is installed.
    let values: ArrayRef = Arc::new(Int64Array::from(vec![7]));
    let correct = [
        EvaluatedArgument::Column(&values),
        EvaluatedArgument::Column(&counts),
    ];
    call_scalar(
        &mut RuntimeScalarMemoryScope::new(&control),
        &mut instance,
        Selection::all(1),
        &correct,
        &control,
    )
    .unwrap();
}

fn narrow_array(
    ty: &arrow::datatypes::DataType,
    values: Vec<Option<i64>>,
) -> arrow::array::ArrayRef {
    use arrow::{
        array::{Int8Array, Int16Array, Int32Array},
        datatypes::DataType,
    };
    match ty {
        DataType::Int8 => Arc::new(Int8Array::from(
            values
                .into_iter()
                .map(|v| v.map(|v| i8::try_from(v).unwrap()))
                .collect::<Vec<_>>(),
        )),
        DataType::Int16 => Arc::new(Int16Array::from(
            values
                .into_iter()
                .map(|v| v.map(|v| i16::try_from(v).unwrap()))
                .collect::<Vec<_>>(),
        )),
        DataType::Int32 => Arc::new(Int32Array::from(
            values
                .into_iter()
                .map(|v| v.map(|v| i32::try_from(v).unwrap()))
                .collect::<Vec<_>>(),
        )),
        _ => panic!("exact narrow fixture width"),
    }
}

fn narrow_rows(values: &arrow::array::ArrayRef) -> Vec<Option<i64>> {
    use arrow::{
        array::{Int8Array, Int16Array, Int32Array},
        datatypes::DataType,
    };
    match values.data_type() {
        DataType::Int8 => values
            .as_any()
            .downcast_ref::<Int8Array>()
            .unwrap()
            .iter()
            .map(|v| v.map(i64::from))
            .collect(),
        DataType::Int16 => values
            .as_any()
            .downcast_ref::<Int16Array>()
            .unwrap()
            .iter()
            .map(|v| v.map(i64::from))
            .collect(),
        DataType::Int32 => values
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .iter()
            .map(|v| v.map(i64::from))
            .collect(),
        _ => panic!("exact narrow result width"),
    }
}

#[test]
fn runtime_scalar_memory_actual_bitwise_bigint_sources_keep_exact_arity_mapping_and_nulls() {
    use arrow::{
        array::{ArrayRef, Int64Array},
        datatypes::DataType,
    };
    use novarocks_scalar_types::FunctionValueType;
    let ty = DataType::Int64;
    for (name, arity) in [
        ("bitwise_and", 2),
        ("bitwise_or", 2),
        ("bitwise_xor", 2),
        ("bitwise_not", 1),
    ] {
        let types = vec![FunctionValueType::new(DataType::Int64, true); arity];
        for (rows, sparse, scalar, compact) in [
            (0, false, false, false),
            (3, false, false, false),
            (3, true, false, false),
            (3, false, true, false),
            (3, true, false, true),
        ] {
            let binding = bound();
            let control = control(Some(&binding), Arc::default());
            let mut instance = actual_scalar(name, &types);
            assert_eq!(instance.contract().value_argument_types().len(), arity);
            let selection = if sparse {
                Selection::try_sparse(3, &[0, 2]).unwrap()
            } else {
                Selection::all(rows)
            };
            let values: ArrayRef = Arc::new(Int64Array::from(if scalar {
                vec![Some(7)]
            } else {
                vec![Some(7), None, Some(-1)]
                    .into_iter()
                    .take(rows)
                    .collect::<Vec<_>>()
            }));
            let right: ArrayRef = Arc::new(Int64Array::from(
                vec![Some(3), Some(2), None]
                    .into_iter()
                    .take(rows)
                    .collect::<Vec<_>>(),
            ));
            let compact_left = compact.then(|| {
                SelectedValues::try_new(
                    selection,
                    &ty,
                    Arc::new(Int64Array::from(vec![Some(7), Some(-1)])),
                    Box::default(),
                )
                .unwrap()
            });
            let compact_right = compact.then(|| {
                SelectedValues::try_new(
                    selection,
                    &ty,
                    Arc::new(Int64Array::from(vec![Some(3), None])),
                    Box::default(),
                )
                .unwrap()
            });
            let left_argument = if compact {
                EvaluatedArgument::SelectedColumn(compact_left.as_ref().unwrap())
            } else if scalar {
                EvaluatedArgument::Scalar(&values)
            } else {
                EvaluatedArgument::Column(&values)
            };
            let right_argument = if compact {
                EvaluatedArgument::SelectedColumn(compact_right.as_ref().unwrap())
            } else {
                EvaluatedArgument::Column(&right)
            };
            let args = [left_argument, right_argument];
            let arguments = &args[..arity];
            let facts = instance
                .invocation_resource_profile()
                .unwrap()
                .requests_for(selection, arguments)
                .unwrap();
            assert_eq!(facts.requests(), if rows == 0 { 4 } else { 6 });
            assert_eq!(
                facts,
                instance
                    .invocation_resource_profile()
                    .unwrap()
                    .requests(selection.len())
                    .unwrap()
            );

            let selected = call_scalar(
                &mut RuntimeScalarMemoryScope::new(&control),
                &mut instance,
                selection,
                arguments,
                &control,
            )
            .unwrap();
            let expected = match (name, scalar) {
                ("bitwise_and", false) => vec![Some(3), None, None],
                ("bitwise_or", false) => vec![Some(7), None, None],
                ("bitwise_xor", false) => vec![Some(4), None, None],
                ("bitwise_not", false) => vec![Some(-8), None, Some(0)],
                ("bitwise_and", true) => vec![Some(3), Some(2), None],
                ("bitwise_or", true) => vec![Some(7), Some(7), None],
                ("bitwise_xor", true) => vec![Some(4), Some(5), None],
                ("bitwise_not", true) => vec![Some(-8); 3],
                _ => unreachable!(),
            };
            let expected = if sparse {
                vec![expected[0], expected[2]]
            } else {
                expected.into_iter().take(rows).collect()
            };
            assert_eq!(selected.values().data_type(), &ty);
            assert_eq!(
                selected
                    .values()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .iter()
                    .collect::<Vec<_>>(),
                expected
            );
            assert!(
                selected
                    .selection()
                    .same_rows_observed(selection, || { Ok::<(), std::convert::Infallible>(()) })
                    .unwrap()
            );
            assert!(selected.errors().is_empty());
        }
    }
}

#[test]
fn runtime_scalar_memory_actual_nine_narrow_sources_keep_original_mapping_and_successful_null() {
    use arrow::{
        array::{ArrayRef, Int32Array},
        datatypes::DataType,
    };
    for ty in [DataType::Int8, DataType::Int16, DataType::Int32] {
        for name in [
            "bitwise_left_shift",
            "bitwise_right_shift_arithmetic",
            "bitwise_right_shift",
        ] {
            for (rows, sparse, scalar) in [
                (0, false, false),
                (3, false, false),
                (3, true, false),
                (3, false, true),
            ] {
                let binding = bound();
                let control = control(Some(&binding), Arc::default());
                let mut instance = actual_shift(name, ty.clone());
                let values = if scalar {
                    narrow_array(&ty, vec![Some(7)])
                } else {
                    narrow_array(&ty, vec![Some(7), None, Some(-1)]).slice(0, rows)
                };
                let counts: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 1]).slice(0, rows));
                let arguments = [
                    if scalar {
                        EvaluatedArgument::Scalar(&values)
                    } else {
                        EvaluatedArgument::Column(&values)
                    },
                    EvaluatedArgument::Column(&counts),
                ];
                let selection = if sparse {
                    Selection::try_sparse(3, &[0, 2]).unwrap()
                } else {
                    Selection::all(rows)
                };
                let facts = instance
                    .invocation_resource_profile()
                    .unwrap()
                    .requests_for(selection, &arguments)
                    .unwrap();
                assert_eq!(facts.requests(), if rows == 0 { 4 } else { 6 });
                assert_eq!(
                    facts,
                    instance
                        .invocation_resource_profile()
                        .unwrap()
                        .requests(selection.len())
                        .unwrap()
                );

                let selected = call_scalar(
                    &mut RuntimeScalarMemoryScope::new(&control),
                    &mut instance,
                    selection,
                    &arguments,
                    &control,
                )
                .unwrap();
                let expected = match (name, scalar) {
                    ("bitwise_left_shift", false) => vec![Some(14), None, Some(-2)],
                    ("bitwise_right_shift_arithmetic", false) => vec![Some(3), None, Some(-1)],
                    ("bitwise_right_shift", false) => {
                        let positive = match ty {
                            DataType::Int8 => i64::from(i8::MAX),
                            DataType::Int16 => i64::from(i16::MAX),
                            DataType::Int32 => i64::from(i32::MAX),
                            _ => unreachable!("narrow source"),
                        };
                        vec![Some(3), None, Some(positive)]
                    }
                    ("bitwise_left_shift", true) => vec![Some(14), Some(28), Some(14)],
                    ("bitwise_right_shift_arithmetic" | "bitwise_right_shift", true) => {
                        vec![Some(3), Some(1), Some(3)]
                    }
                    _ => unreachable!(),
                };
                let expected = if sparse {
                    vec![expected[0], expected[2]]
                } else {
                    expected.into_iter().take(rows).collect()
                };
                assert_eq!(selected.values().data_type(), &ty);
                assert_eq!(narrow_rows(selected.values()), expected);
                assert!(selected.errors().is_empty());
            }
        }
    }
}

#[test]
fn runtime_scalar_memory_abs_preflights_the_primitive_builder_and_row_errors() {
    use arrow::{
        array::{ArrayRef, Int64Array},
        datatypes::DataType,
    };
    use novarocks_scalar_types::FunctionValueType;
    let binding = bound();
    let control = control(Some(&binding), Arc::default());
    let mut instance = actual_scalar("abs", &[FunctionValueType::new(DataType::Int64, true)]);
    let values: ArrayRef = Arc::new(Int64Array::from(vec![Some(-14), Some(i64::MIN), None]));
    let arguments = [EvaluatedArgument::Column(&values)];
    let selection = Selection::all(3);
    let profile = instance.invocation_resource_profile().unwrap();
    let facts = profile.requests_for(selection, &arguments).unwrap();
    assert_eq!(facts, profile.requests(3).unwrap());
    assert_eq!(facts.requests(), 8 + values.len());
    let selected = call_scalar(
        &mut RuntimeScalarMemoryScope::new(&control),
        &mut instance,
        selection,
        &arguments,
        &control,
    )
    .unwrap();
    assert_eq!(selected.errors().len(), 1);
    assert_eq!(selected.errors()[0].selected_ordinal(), 1);
    assert_eq!(
        selected
            .values()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        [Some(14), None, None]
    );
}

#[test]
fn runtime_scalar_memory_uncovered_original_source_has_no_host_substitution() {
    use arrow::{
        array::{ArrayRef, Int64Array, StringViewArray},
        datatypes::DataType,
    };
    use novarocks_scalar_types::FunctionValueType;
    let control = control(None, Arc::default());
    // Variable-width text output has no primitive builder profile.
    let mut instance = actual_scalar(
        "format_number",
        &[FunctionValueType::new(DataType::Int64, true)],
    );
    assert!(instance.invocation_resource_profile().is_none());
    let values: ArrayRef = Arc::new(Int64Array::from(vec![Some(-14)]));
    let arguments = [EvaluatedArgument::Column(&values)];

    let selected = call_scalar(
        &mut RuntimeScalarMemoryScope::new(&control),
        &mut instance,
        Selection::all(1),
        &arguments,
        &control,
    )
    .unwrap();
    assert_eq!(
        selected
            .values()
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some("-14")]
    );
}
