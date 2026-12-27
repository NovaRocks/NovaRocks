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

use std::{sync::Arc, time::Duration};

use super::support::{
    Control, argument, arguments, bind, catalogue, check, decimal, error, prepare,
    resolve_exact_scalar, scalar_result,
};
use arrow_array::{ArrayRef, Decimal128Array, Float32Array, Float64Array, Int8Array, Int32Array};
use arrow_schema::DataType;
use novarocks_functions::{
    ConstantPolicy, ConstantValidation, ConstantValue, DataFailureReason, EvaluatedArgument,
    FunctionArgument, FunctionArgumentType, FunctionBindingError,
    FunctionIntrinsicRowError::{MayRaise, NoRowError},
    FunctionKind, FunctionResultType, FunctionValueType, KernelEvaluationControl, KernelFailure,
    Selection,
    testkit::{
        CallBinding, CallCase, bundle_metadata,
        scalar::ExpectedRow::{SqlNull, Value},
    },
};
use novarocks_numeric_functions::NumericFunctions;
use novarocks_scalar_types::CompilePhase;

#[test]
fn public_forms_have_distinct_type_declarations() {
    for (name, count, scaled) in [
        ("round", 14, "decimal(rp,s)"),
        ("truncate", 4, "decimal(p,s)"),
    ] {
        let public = catalogue()
            .public_function_overloads()
            .filter(|entry| entry.name == name)
            .collect::<Vec<_>>();
        assert_eq!(public.len(), count);
        let has = |input: &str, result: &str| {
            public
                .iter()
                .any(|entry| entry.argument_types == input && entry.return_type == result)
        };
        for input in ["real", "double", "tinyint", "smallint", "integer", "bigint"] {
            assert_eq!(
                has(input, input),
                name == "round" || matches!(input, "real" | "double")
            );
            assert_eq!(has(&format!("{input}, integer"), input), name == "round");
        }
        assert!(has("decimal(p,s)", "decimal(rp,0)"));
        assert!(has("decimal(p,s), integer", scaled));
    }
}

#[test]
fn conversions_and_refusals_preserve_the_numeric_and_digits_domains() {
    use DataType::*;
    for (name, expected) in [("round", Int8), ("truncate", Decimal128(1, 0))] {
        for input in [vec![Null], vec![Null, Null]] {
            let bound = bind(name, &input).unwrap();
            assert_eq!(
                bound.selected.result_type,
                FunctionResultType::Scalar(FunctionValueType::new(expected.clone(), true))
            );
        }
        for digits in [Null, Int8, Int16, Int32] {
            let bound = bind(name, &[Decimal128(4, 2), digits.clone()]).unwrap();
            assert_eq!(
                bound.selected.argument_types[1],
                FunctionArgumentType::Value(FunctionValueType::new(Int32, digits == Null))
            );
        }
        for input in [
            vec![Utf8],
            vec![Boolean],
            vec![Decimal128(4, -1)],
            vec![Int32, Int64],
            vec![Int32, Float32],
            vec![Int32, Decimal128(3, 0)],
        ] {
            assert_eq!(
                bind(name, &input).unwrap_err(),
                FunctionBindingError::NoMatchingOverload,
                "{name} {input:?}"
            );
        }
    }
    for (ty, precision) in [(Int8, 3), (Int16, 5), (Int32, 10), (Int64, 19)] {
        for inputs in [vec![ty.clone()], vec![ty.clone(), Int16]] {
            let selected = bind("truncate", &inputs).unwrap().selected;
            let expected = FunctionValueType::new(Decimal128(precision, 0), false);
            assert_eq!(
                selected.argument_types[0],
                FunctionArgumentType::Value(expected.clone())
            );
            assert_eq!(selected.result_type, FunctionResultType::Scalar(expected));
            assert_eq!(
                bind("round", &inputs).unwrap().selected.result_type,
                FunctionResultType::Scalar(FunctionValueType::new(ty.clone(), false))
            );
        }
    }
    for ty in [Float32, Float64] {
        assert_eq!(
            bind("truncate", &[ty, Int32]).unwrap_err(),
            FunctionBindingError::NoMatchingOverload
        );
    }
}

fn test_i32_constant(value: i32) -> ConstantValue {
    // Use the SQL literal's validation phase and bounds for the digits argument.
    let ty = FunctionValueType::new(DataType::Int32, false);
    ConstantValue::from_i32(
        Arc::new(ty.try_to_field("literal").unwrap()),
        ty,
        value,
        ConstantValidation::bounded(ConstantPolicy {
            max_rows: 1 << 20,
            max_array_nodes: 1 << 20,
            max_logical_elements: 1 << 24,
            max_retained_buffer_bytes: 1 << 30,
            max_type_depth: 64,
            max_type_nodes: 4096,
            max_dictionary_depth: 64,
            max_metadata_bytes: 1 << 20,
            max_library_validation_work: 1 << 30,
            max_library_validation_bytes: 1 << 32,
        }),
        CompilePhase::Validate,
        &Control,
    )
    .unwrap()
}

#[test]
fn literal_dependent_dynamic_scalars_freeze_exact_result_shapes() {
    let catalog = bundle_metadata(&[&NumericFunctions]);
    let rounded = resolve_exact_scalar(
        &catalog,
        "round",
        &[
            argument(FunctionValueType::new(DataType::Decimal128(18, 6), false)),
            FunctionArgument::Value {
                value_type: FunctionValueType::new(DataType::Int32, false),
                constant: Some(test_i32_constant(2)),
            },
        ],
    );
    assert_eq!(
        scalar_result(&rounded).data_type().clone(),
        DataType::Decimal128(19, 6)
    );
}

#[test]
fn decimal_shape_and_call_effects_refine_the_original_declaration() {
    use DataType::*;
    for (name, ty, with_digits, result, own) in [
        ("round", Int8, false, Int8, NoRowError),
        ("round", Int16, true, Int16, MayRaise),
        ("round", Float32, true, Float32, NoRowError),
        ("round", Float64, true, Float64, NoRowError),
        (
            "round",
            Decimal128(6, 6),
            false,
            Decimal128(1, 0),
            NoRowError,
        ),
        (
            "round",
            Decimal128(38, 0),
            false,
            Decimal128(38, 0),
            NoRowError,
        ),
        (
            "round",
            Decimal128(18, 3),
            false,
            Decimal128(16, 0),
            NoRowError,
        ),
        (
            "round",
            Decimal128(17, 3),
            true,
            Decimal128(18, 3),
            NoRowError,
        ),
        (
            "round",
            Decimal128(18, 3),
            true,
            Decimal128(19, 3),
            MayRaise,
        ),
        (
            "round",
            Decimal128(38, 3),
            true,
            Decimal128(38, 3),
            MayRaise,
        ),
        (
            "truncate",
            Decimal128(6, 6),
            false,
            Decimal128(1, 0),
            NoRowError,
        ),
        (
            "truncate",
            Decimal128(38, 3),
            true,
            Decimal128(38, 3),
            NoRowError,
        ),
    ] {
        let mut args = vec![argument(FunctionValueType::new(ty, false))];
        if with_digits {
            args.push(argument(FunctionValueType::new(Int32, true)))
        }
        let call = CallCase::scalar(name, catalogue(), CallBinding::User(name), &args);
        let bound = call.bind(&Control).unwrap();
        assert_eq!(
            bound.selected.result_type,
            FunctionResultType::Scalar(FunctionValueType::new(result, with_digits))
        );
        let metadata = catalogue()
            .metadata()
            .resolve_bound_user(name, FunctionKind::Scalar, call.request, &Control)
            .unwrap();
        assert_eq!(
            metadata.semantics.intrinsic_row_error,
            if name == "round" {
                MayRaise
            } else {
                NoRowError
            }
        );
        let fresh = call.prepare_fresh(&bound, &Control).unwrap();
        let effects = fresh.call_contract().effects();
        assert_eq!(effects.own_row_error, own);
        let frozen = call.prepare_frozen(&bound, effects, &Control).unwrap();
        assert_eq!(frozen.call_contract().effects(), effects);
        assert_eq!(
            fresh.implementation().implementation.as_str(),
            format!("builtin.scalar/{name}/selected-v2")
        );
    }
}

#[test]
fn floating_round_preserves_ties_nonfinite_values_and_zero_signs() {
    check(
        "round",
        &[Arc::new(Float32Array::from(vec![
            1.5,
            -1.5,
            f32::INFINITY,
            -0.0,
        ]))],
        Arc::new(Float32Array::from(vec![2.0, -2.0, f32::INFINITY, 0.0])),
        false,
        &[Value, Value, Value, Value],
    );
    let double = Arc::new(Float64Array::from(vec![
        Some(f64::NAN),
        Some(-1.0),
        Some(-0.0),
        None,
    ]));
    let digits = Arc::new(Int32Array::from(vec![0, -500, 0, 0]));
    check(
        "round",
        &[double, digits],
        Arc::new(Float64Array::from(vec![
            Some(f64::NAN),
            Some(-0.0),
            Some(0.0),
            None,
        ])),
        true,
        &[Value, Value, Value, SqlNull],
    );
    check(
        "truncate",
        &[Arc::new(Float64Array::from(vec![
            f64::INFINITY,
            -0.12,
            -1.9,
            1.9,
        ]))],
        Arc::new(Float64Array::from(vec![f64::INFINITY, -0.0, -1.0, 1.0])),
        false,
        &[Value, Value, Value, Value],
    );
}

#[test]
fn decimal_digits_preserve_exact_coefficients_and_nulls() {
    let raw = Arc::new(
        Decimal128Array::from(vec![
            Some(2550),
            Some(2550),
            Some(2550),
            Some(-2550),
            Some(50),
            None,
        ])
        .with_precision_and_scale(4, 2)
        .unwrap(),
    );
    let digits = Arc::new(Int32Array::from(vec![0, 1, -1, -1, i32::MIN, 0]));
    let expected = Arc::new(
        Decimal128Array::from(vec![
            Some(2600),
            Some(2550),
            Some(3000),
            Some(-3000),
            Some(0),
            None,
        ])
        .with_precision_and_scale(5, 2)
        .unwrap(),
    );
    check(
        "round",
        &[raw, digits],
        expected,
        true,
        &[Value, Value, Value, Value, Value, SqlNull],
    );
    let exact = 123_456_789_123_456_789_123_255_i128;
    let source = Arc::new(
        Decimal128Array::from(vec![Some(exact), Some(-2550), Some(2550), None])
            .with_precision_and_scale(30, 2)
            .unwrap(),
    ) as ArrayRef;
    for (name, p, s, expected) in [
        (
            "truncate",
            28,
            0,
            vec![Some(exact / 100), Some(-25), Some(25), None],
        ),
        (
            "round",
            29,
            0,
            vec![Some(exact / 100 + 1), Some(-26), Some(26), None],
        ),
    ] {
        check(
            name,
            std::slice::from_ref(&source),
            Arc::new(
                Decimal128Array::from(expected)
                    .with_precision_and_scale(p, s)
                    .unwrap(),
            ),
            true,
            &[Value, Value, Value, SqlNull],
        );
    }
    let expected = Arc::new(
        Decimal128Array::from(vec![Some(exact - 5), Some(-2000), Some(0), None])
            .with_precision_and_scale(30, 2)
            .unwrap(),
    );
    check(
        "truncate",
        &[source, Arc::new(Int32Array::from(vec![1, -1, i32::MIN, 0]))],
        expected,
        true,
        &[Value, Value, Value, SqlNull],
    );
}

#[test]
fn checked_integer_width_and_long_decimal_rescale_fail_at_selected_rows_only() {
    let overflow = error(
        DataFailureReason::NumericOutOfRange,
        "numeric overflow in rounding",
    );
    let inputs = [
        Arc::new(Int8Array::from(vec![127, 12, -125, 13, 15])) as ArrayRef,
        Arc::new(Int32Array::from(vec![-1; 5])),
    ];
    check(
        "round",
        &inputs,
        Arc::new(Int8Array::from(vec![
            None,
            Some(10),
            None,
            Some(10),
            Some(20),
        ])),
        false,
        &[overflow.clone(), Value, overflow.clone(), Value, Value],
    );
    let large = 12_345_678_912_345_678_912_325_i128;
    let digits = Arc::new(Int32Array::from(vec![i32::MIN, i32::MAX, i32::MIN, 0, 0]));
    let expected = Arc::new(
        Decimal128Array::from(vec![None, Some(2550), None, Some(2600), Some(-2600)])
            .with_precision_and_scale(24, 2)
            .unwrap(),
    );
    check(
        "round",
        &[
            decimal(vec![large, 2550, large, 2550, -2550], 23, 2),
            digits,
        ],
        expected,
        false,
        &[overflow.clone(), Value, overflow, Value, Value],
    );
}

#[test]
fn cancellation_before_publication_latches_the_original_instance() {
    struct CancelAtBatchWork;
    impl KernelEvaluationControl for CancelAtBatchWork {
        fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
            if units == novarocks_functions::MAX_UNOBSERVED_KERNEL_WORK {
                return Err(KernelFailure::Cancelled);
            }
            Ok(())
        }
        fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
            panic!("rounding must not wait")
        }
    }
    let values = [Arc::new(Float64Array::from(vec![3.5; 300])) as ArrayRef];
    let runtime = [EvaluatedArgument::Column(&values[0])];
    for name in ["round", "truncate"] {
        let mut call = prepare(name, &arguments(&values));
        assert!(matches!(
            call.evaluate(Selection::all(300), &runtime, &CancelAtBatchWork),
            Err(KernelFailure::Cancelled)
        ));
        assert!(matches!(
            call.evaluate(Selection::all(300), &runtime, &Control),
            Err(KernelFailure::InstanceFailed)
        ));
    }
}

#[test]
fn fresh_and_frozen_calls_reject_stale_arity_identity_result_and_effects() {
    use novarocks_functions::{FunctionOverloadId, testkit::BoundCall};
    use novarocks_scalar_types::{FunctionArgumentTypes, ValueLogicalType};
    for name in ["round", "truncate", "abs", "sqrt"] {
        let input = [argument(FunctionValueType::new(DataType::Float64, true))];
        let call = CallCase::scalar(name, catalogue(), CallBinding::User(name), &input);
        let bound = call.bind(&Control).unwrap();
        let fresh = call.prepare_fresh(&bound, &Control).unwrap();
        let effects = fresh.call_contract().effects();
        let mut changed = effects.clone();
        changed.own_row_error = MayRaise;
        assert!(call.prepare_frozen(&bound, &changed, &Control).is_err());
        for change in 0..3 {
            let mut selection = (*bound.selected).clone();
            match change {
                0 => {
                    selection.argument_types =
                        FunctionArgumentTypes::from_pure_boxed(Box::default())
                }
                1 => {
                    selection.overload =
                        FunctionOverloadId::try_new(format!("builtin.scalar/{name}/dynamic-v1"))
                            .unwrap()
                }
                _ => {
                    selection.result_type =
                        FunctionResultType::Scalar(FunctionValueType::new(DataType::Int64, true))
                }
            }
            let stale = BoundCall {
                function_id: bound.function_id.clone(),
                kind: bound.kind,
                selected: Arc::new(selection),
            };
            assert!(call.prepare_fresh(&stale, &Control).is_err());
            assert!(call.prepare_frozen(&stale, effects, &Control).is_err());
        }
        for domain in [
            ValueLogicalType::Physical,
            ValueLogicalType::Uuid,
            ValueLogicalType::LargeInt,
        ] {
            let ty = FunctionValueType::try_with_logical_type(
                DataType::FixedSizeBinary(16),
                false,
                domain,
            )
            .unwrap();
            let args = [argument(ty)];
            let bad = CallCase::scalar(name, catalogue(), CallBinding::User(name), &args);
            assert_eq!(
                bad.bind(&Control).unwrap_err(),
                FunctionBindingError::NoMatchingOverload
            );
        }
    }
}
