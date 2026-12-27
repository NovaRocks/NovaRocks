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

use super::support::{
    Control, argument, bind, check, decimal, error, resolve_exact_scalar, scalar_result,
};
use arrow_array::{
    ArrayRef, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
};
use arrow_schema::DataType;
use novarocks_functions::{
    DataFailureReason, FunctionArgumentType, FunctionBindingError, FunctionBindingRequest,
    FunctionIntrinsicRowError::{MayRaise, NoRowError},
    FunctionKind, FunctionResultType, FunctionValueType,
    testkit::{
        bundle_metadata,
        scalar::ExpectedRow::{SqlNull, Value},
    },
};
use novarocks_numeric_functions::NumericFunctions;
use std::sync::Arc;

#[test]
fn abs_exact_bindings_freeze_same_input_and_output_widths() {
    let catalog = bundle_metadata(&[&NumericFunctions]);
    let control = Control;
    let negate = novarocks_scalar_types::OperatorFunction::Negation.function_id();
    for input in [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::Float32,
        DataType::Float64,
        DataType::Decimal128(18, 3),
    ] {
        for nullable in [false, true] {
            let input_type = FunctionValueType::new(input.clone(), nullable);
            let arguments = [argument(input_type.clone())];
            let request = FunctionBindingRequest {
                expected_result_type: None,
                arguments: &arguments,
                logical_argument_count: 1,
            };
            let binding = resolve_exact_scalar(&catalog, "abs", &arguments);
            assert_eq!(scalar_result(&binding), &input_type);
            assert_eq!(
                binding.selected.argument_types.as_ref(),
                &[FunctionArgumentType::Value(input_type.clone())]
            );
            catalog
                .validate_bound(&binding, request, &control)
                .expect("the frozen ABS profile must validate without changing the input type");

            let negation = catalog
                .resolve_bound_trusted_by_id(&negate, FunctionKind::Scalar, request, &control)
                .expect("the exact negation overload for this input");
            assert_eq!(scalar_result(&negation), &input_type);
        }
    }
}

#[test]
fn abs_exact_binding_rejects_a_stale_promoted_integer_result() {
    let catalog = bundle_metadata(&[&NumericFunctions]);
    for (input, retired_result) in [
        (
            DataType::Int8,
            FunctionValueType::new(DataType::Int16, true),
        ),
        (
            DataType::Int16,
            FunctionValueType::new(DataType::Int32, true),
        ),
        (
            DataType::Int32,
            FunctionValueType::new(DataType::Int64, true),
        ),
        (
            DataType::Int64,
            FunctionValueType::try_with_logical_type(
                DataType::FixedSizeBinary(16),
                true,
                novarocks_scalar_types::ValueLogicalType::LargeInt,
            )
            .unwrap(),
        ),
    ] {
        let arguments = [argument(FunctionValueType::new(input, true))];
        let mut binding = resolve_exact_scalar(&catalog, "abs", &arguments);
        binding.selected.result_type = FunctionResultType::Scalar(retired_result);
        assert!(
            catalog
                .validate_bound(
                    &binding,
                    FunctionBindingRequest {
                        expected_result_type: None,
                        arguments: &arguments,
                        logical_argument_count: 1,
                    },
                    &Control,
                )
                .is_err(),
            "a stale promoted result must fail exact catalog validation before encoding"
        );
    }
}

#[test]
fn signed_abs_checks_its_selected_width_and_preserves_later_rows() {
    macro_rules! check_signed {
        ($array:ty,$native:ty) => {{
            let input = Arc::new(<$array>::from(vec![0, <$native>::MIN, -6, 7])) as ArrayRef;
            let result = Arc::new(<$array>::from(vec![Some(0), None, Some(6), Some(7)]));
            let report = check(
                "abs",
                &[input],
                result,
                false,
                &[
                    Value,
                    error(
                        DataFailureReason::NumericOutOfRange,
                        "Absolute value exceeds the signed result width",
                    ),
                    Value,
                    Value,
                ],
            );
            assert_eq!(report.pair.call_effects().own_row_error, MayRaise);
        }};
    }
    check_signed!(Int8Array, i8);
    check_signed!(Int16Array, i16);
    check_signed!(Int32Array, i32);
    check_signed!(Int64Array, i64);
    for bad in [DataType::Utf8, DataType::Boolean] {
        assert_eq!(
            bind("abs", &[bad]).unwrap_err(),
            FunctionBindingError::NoMatchingOverload
        );
    }
}

#[test]
fn decimal_math_keeps_scale_or_derives_integral_precision() {
    for (name, p, s, values) in [
        ("abs", 4, 2, vec![154, 154, 0, 100]),
        ("sign", 1, 0, vec![-1, 1, 0, -1]),
        ("floor", 3, 0, vec![-2, 1, 0, -1]),
        ("ceil", 3, 0, vec![-1, 2, 0, -1]),
        ("ceiling", 3, 0, vec![-1, 2, 0, -1]),
    ] {
        let report = check(
            name,
            &[decimal(vec![-154, 154, 0, -100], 4, 2)],
            decimal(values, p, s),
            false,
            &[Value, Value, Value, Value],
        );
        assert_eq!(report.pair.call_effects().own_row_error, NoRowError);
    }
}

#[test]
fn sign_preserves_negative_zero_and_nan_and_abs_clears_the_sign_bit() {
    let input = Arc::new(Float32Array::from(vec![
        f32::NAN,
        -0.0,
        f32::NEG_INFINITY,
        2.0,
    ])) as ArrayRef;
    for (name, expected) in [
        ("sign", vec![f32::NAN, -0.0, -1.0, 1.0]),
        ("abs", vec![f32::NAN, 0.0, f32::INFINITY, 2.0]),
    ] {
        let report = check(
            name,
            std::slice::from_ref(&input),
            Arc::new(Float32Array::from(expected)),
            false,
            &[Value, Value, Value, Value],
        );
        assert_eq!(report.pair.call_effects().own_row_error, NoRowError);
    }
}

#[test]
fn log_base_keeps_order_and_non_finite_results() {
    let base = Arc::new(Float64Array::from(vec![
        Some(2.0),
        Some(8.0),
        Some(2.0),
        Some(1.0),
        Some(-2.0),
        None,
    ]));
    let values = Arc::new(Float64Array::from(vec![8.0, 2.0, 0.0, 8.0, 8.0, 8.0]));
    check(
        "log",
        &[base, values],
        Arc::new(Float64Array::from(vec![
            Some(3.0),
            Some(0.33333333333333337),
            Some(f64::NEG_INFINITY),
            Some(f64::INFINITY),
            Some(f64::NAN),
            None,
        ])),
        true,
        &[Value, Value, Value, Value, Value, SqlNull],
    );
}

#[test]
fn elementary_math_uses_exact_names_and_real_constants() {
    use std::f64::consts::{E, FRAC_PI_2, FRAC_PI_4, PI};
    for (name, value) in [("pi", PI), ("e", E)] {
        check(
            name,
            &[],
            Arc::new(Float64Array::from(vec![value; 4])),
            false,
            &[Value, Value, Value, Value],
        );
    }
    for (name, value, expected) in [
        ("sqrt", -1.0, f64::NAN),
        ("cbrt", -8.0, -2.0),
        ("exp", 1.0, E),
        ("ln", E, 1.0),
        ("log2", 8.0, 3.0),
        ("log10", 100.0, 2.0),
        ("sin", FRAC_PI_2, 1.0),
        ("cos", PI, -1.0),
        ("tan", FRAC_PI_4, 1.0),
        ("asin", 1.0, FRAC_PI_2),
        ("acos", -1.0, PI),
        ("atan", 1.0, FRAC_PI_4),
        ("radians", 180.0, PI),
        ("degrees", PI, 180.0),
    ] {
        check(
            name,
            &[Arc::new(Float64Array::from(vec![value; 4]))],
            Arc::new(Float64Array::from(vec![expected; 4])),
            false,
            &[Value, Value, Value, Value],
        );
    }
}

#[test]
fn abs_clears_only_the_ieee_sign_bit_including_nan_payloads() {
    use super::support::{arguments, prepare};
    use novarocks_functions::{EvaluatedArgument, Selection};
    macro_rules! exact {
        ($array:ty,$ty:ty,$bits:expr,$mask:expr) => {{
            let bits = $bits;
            let input =
                Arc::new(<$array>::from_iter_values(bits.map(<$ty>::from_bits))) as ArrayRef;
            let mut kernel = prepare("abs", &arguments(std::slice::from_ref(&input)));
            let inputs = [EvaluatedArgument::Column(&input)];
            let output = kernel
                .evaluate(Selection::all(bits.len()), &inputs, &Control)
                .unwrap();
            let values = output.values().as_any().downcast_ref::<$array>().unwrap();
            assert!(output.errors().is_empty());
            for (row, bits) in bits.iter().enumerate() {
                assert_eq!(values.value(row).to_bits(), bits & $mask);
            }
        }};
    }
    exact!(
        Float32Array,
        f32,
        [
            0x80000000, 0, 0xff800000, 0x7f800000, 0xffc12345, 0x7fc54321, 0xbf800000
        ],
        0x7fffffff
    );
    exact!(
        Float64Array,
        f64,
        [
            0x8000000000000000,
            0,
            0xfff0000000000000,
            0x7ff0000000000000,
            0xfff8123456789abc,
            0x7ff8abcdef123456,
            0xbff0000000000000
        ],
        0x7fffffffffffffff
    );
}

#[test]
fn abs_preserves_decimal_scale_and_validates_only_selected_values() {
    use super::support::{arguments, prepare};
    use arrow_array::Decimal128Array;
    use novarocks_functions::{EvaluatedArgument, KernelFailure, Selection};
    for (p, s, magnitude) in [
        (3, 1, 999_i128),
        (18, -2, 123456789012345678),
        (38, 7, 99999999999999999999999999999999999999),
    ] {
        let typed = |values: Vec<Option<i128>>| {
            Arc::new(
                Decimal128Array::from(values)
                    .with_precision_and_scale(p, s)
                    .unwrap(),
            ) as ArrayRef
        };
        check(
            "abs",
            &[typed(vec![
                Some(-magnitude),
                Some(0),
                Some(magnitude),
                None,
            ])],
            typed(vec![Some(magnitude), Some(0), Some(magnitude), None]),
            true,
            &[Value, Value, Value, SqlNull],
        );
    }
    let input = decimal(vec![9999, -123, 9999], 3, 1);
    let mut kernel = prepare("abs", &arguments(std::slice::from_ref(&input)));
    let args = [EvaluatedArgument::Column(&input)];
    let sparse = Selection::try_sparse(3, &[1]).unwrap();
    let output = kernel.evaluate(sparse, &args, &Control).unwrap();
    assert_eq!(
        output.values().to_data(),
        decimal(vec![123], 3, 1).to_data()
    );
    assert!(output.errors().is_empty());
    assert!(matches!(
        kernel.evaluate(Selection::all(3), &args, &Control),
        Err(KernelFailure::Internal(_))
    ));
}

#[test]
fn abs_and_sqrt_broadcast_only_the_selected_constant_ordinal() {
    use super::support::prepare;
    use novarocks_functions::{ConstantPolicy, ConstantPool, EvaluatedArgument, Selection};
    use novarocks_scalar_types::CompilePhase;
    for (name, array, expected) in [
        (
            "abs",
            Arc::new(Int8Array::from(vec![None, Some(-3), Some(-8)])) as ArrayRef,
            Arc::new(Int8Array::from(vec![8, 8])) as ArrayRef,
        ),
        (
            "sqrt",
            Arc::new(Float64Array::from(vec![None, Some(-1.0), Some(9.0)])),
            Arc::new(Float64Array::from(vec![3.0, 3.0])),
        ),
    ] {
        let ty = FunctionValueType::new(array.data_type().clone(), true);
        // The original constant fixture fits three values and validation scratch.
        let policy = ConstantPolicy {
            max_rows: 3,
            max_array_nodes: 1,
            max_logical_elements: 3,
            max_retained_buffer_bytes: 1024,
            max_type_depth: 1,
            max_type_nodes: 1,
            max_dictionary_depth: 0,
            max_metadata_bytes: 1024,
            max_library_validation_work: 4096,
            max_library_validation_bytes: 8192,
        };
        let pool = ConstantPool::try_new(
            Arc::new(ty.try_to_field("input").unwrap()),
            ty.clone(),
            array.to_data(),
            policy,
            CompilePhase::Validate,
            &Control,
        )
        .unwrap();
        let value = pool.value(2).unwrap();
        let args = [EvaluatedArgument::Constant(&value)];
        let mut kernel = prepare(name, &[argument(ty)]);
        let output = kernel
            .evaluate(Selection::try_sparse(8, &[1, 6]).unwrap(), &args, &Control)
            .unwrap();
        assert_eq!(output.values().to_data(), expected.to_data());
        assert!(Arc::ptr_eq(value.pool().array(), pool.array()));
    }
}

#[test]
fn primitive_output_extent_and_long_batch_control_are_checked_before_publication() {
    use super::support::prepare;
    use novarocks_functions::{
        EvaluatedArgument, MAX_UNOBSERVED_KERNEL_WORK, Selection,
        authoring::row::{FailureClass, FailureProjection},
        testkit::ControlEvent,
    };
    let scalar = Arc::new(Float64Array::from(vec![1.0])) as ArrayRef;
    for name in ["abs", "sqrt", "log", "pi", "e"] {
        let arity = match name {
            "log" => 2,
            "pi" | "e" => 0,
            _ => 1,
        };
        let args = vec![argument(FunctionValueType::new(DataType::Float64, true)); arity];
        let mut kernel = prepare(name, &args);
        let runtime = vec![EvaluatedArgument::Scalar(&scalar); arity];
        let failure = kernel
            .evaluate(Selection::all(usize::MAX), &runtime, &Control)
            .expect_err("the output extent cannot be represented");
        assert_eq!(failure.failure_fact().class(), FailureClass::Representation);
    }
    let rows = MAX_UNOBSERVED_KERNEL_WORK as usize + 64;
    let report = check(
        "abs",
        &[Arc::new(Int64Array::from(vec![i64::MIN + 1; rows]))],
        Arc::new(Int64Array::from(vec![i64::MAX; rows])),
        false,
        &vec![Value; rows],
    );
    let trace = &report.runs[0].trace;
    assert!(trace.events.contains(&ControlEvent::Checkpoint {
        units: MAX_UNOBSERVED_KERNEL_WORK
    }));
    assert_eq!(
        report.evaluation_replays.len(),
        trace.injectable_positions().count() * 7
    );
}
