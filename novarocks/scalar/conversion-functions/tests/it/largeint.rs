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

use super::*;
use ExpectedRow::{SqlNull, Value};
use arrow_array::{
    BooleanArray, Decimal128Array, Decimal256Array, Float32Array, Float64Array, Int8Array,
    Int16Array, Int32Array,
};
use novarocks_functions::{
    CastOperation, CastRowResult, ConstantPolicy, ConstantPool, KernelEvaluationControl,
    PreparedCastRecipe, SelectedValues, authoring::i256,
    value_conversion::conversion_intermediate_type,
};
use novarocks_scalar_types::CompilePhase;

fn target() -> FunctionValueType {
    FunctionValueType::new(
        DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
        true,
    )
}
fn compose(
    argument: EvaluatedArgument<'_>,
    selection: Selection<'_>,
    control: &dyn KernelEvaluationControl,
) -> Result<Vec<CastRowResult>, KernelFailure> {
    let source = large_type();
    let target = target();
    let intermediate = conversion_intermediate_type(&source, &target)
        .unwrap()
        .unwrap();
    let mut narrowing = instance(&prepare(
        LargeIntSigned,
        &source,
        &intermediate,
        ReportError,
    ));
    let calendar = PreparedCastRecipe::try_new(
        CastOperation::Carrier,
        &intermediate,
        &target,
        DecimalOverflowPolicy::ReportError,
        true,
        None,
        &CompileRecorder::new(None),
    )
    .unwrap();
    let arguments = [argument];
    let narrowed = narrowing.evaluate_checked(selection, &arguments, control)?;
    assert!(narrowed.errors().is_empty());
    let mut result = Vec::new();
    for (ordinal, row) in selection.iter().enumerate() {
        result.push(calendar.evaluate_row(
            EvaluatedArgument::SelectedColumn(&narrowed),
            ordinal,
            row,
            control,
        )?);
    }
    Ok(result)
}
#[test]
fn largeint_datetime_real_two_stage_recipe_preserves_checked_narrowing_and_calendar_null_grammar() {
    let input = large(&[
        Some(-18446744073709551494),
        Some(18446744073709551615),
        Some(i128::MIN),
        Some(i128::MAX),
        Some(i64::MIN as i128),
        Some(i64::MAX as i128),
        Some(0),
        Some(1),
        Some(19700101000000),
        Some(20240229123456),
        Some(20240230000000),
        None,
    ]);
    let output = compose(
        EvaluatedArgument::Column(&input),
        Selection::all(12),
        &EvaluationRecorder::new(false, None),
    )
    .unwrap();
    assert_eq!(
        output,
        vec![
            CastRowResult::Null,
            CastRowResult::Null,
            CastRowResult::Null,
            CastRowResult::Null,
            CastRowResult::Null,
            CastRowResult::Null,
            CastRowResult::Null,
            CastRowResult::Null,
            CastRowResult::Timestamp(0),
            CastRowResult::Timestamp(1709210096000000),
            CastRowResult::Null,
            CastRowResult::Null
        ]
    );
}
#[test]
fn largeint_datetime_sparse_scalar_and_exact_constant_ordinal_keep_real_addresses() {
    let values = large(&[
        Some(18446744073709551615),
        Some(20240229123456),
        None,
        Some(19700101000000),
    ]);
    let rows = [1, 2, 3];
    let selection = Selection::try_sparse(4, &rows).unwrap();
    let compact = SelectedValues::try_new(
        selection,
        &DataType::FixedSizeBinary(16),
        values.slice(1, 3),
        Box::default(),
    )
    .unwrap();
    let expected = vec![
        CastRowResult::Timestamp(1709210096000000),
        CastRowResult::Null,
        CastRowResult::Timestamp(0),
    ];
    for argument in [
        EvaluatedArgument::Column(&values),
        EvaluatedArgument::SelectedColumn(&compact),
    ] {
        assert_eq!(
            compose(argument, selection, &EvaluationRecorder::new(false, None)).unwrap(),
            expected
        );
    }
    let source = large_type();
    let pool = ConstantPool::try_new(
        Arc::new(source.try_to_field("actual").unwrap()),
        source,
        values.to_data(),
        ConstantPolicy {
            max_rows: 8,
            max_array_nodes: 8,
            max_logical_elements: 64,
            max_retained_buffer_bytes: 4096,
            max_type_depth: 8,
            max_type_nodes: 64,
            max_dictionary_depth: 4,
            max_metadata_bytes: 1024,
            max_library_validation_work: 1 << 20,
            max_library_validation_bytes: 1 << 20,
        },
        CompilePhase::FunctionSpecialization,
        &CompileRecorder::new(None),
    )
    .unwrap();
    let value = pool.value(1).unwrap();
    assert_eq!(value.ordinal(), 1);
    let scalar = values.slice(1, 1);
    for argument in [
        EvaluatedArgument::Constant(&value),
        EvaluatedArgument::Scalar(&scalar),
    ] {
        assert_eq!(
            compose(
                argument,
                Selection::all(2),
                &EvaluationRecorder::new(false, None)
            )
            .unwrap(),
            vec![CastRowResult::Timestamp(1709210096000000); 2]
        );
    }
    let null = pool.value(2).unwrap();
    assert_eq!(
        compose(
            EvaluatedArgument::Constant(&null),
            Selection::all(2),
            &EvaluationRecorder::new(false, None)
        )
        .unwrap(),
        vec![CastRowResult::Null; 2]
    );
}
#[test]
fn largeint_datetime_real_both_stage_callbacks_preserve_first_typed_failure_without_tail() {
    let input = large(&[Some(20240229123456), Some(18446744073709551615)]);
    let evaluate = |recorder: &EvaluationRecorder| {
        compose(
            EvaluatedArgument::Column(&input),
            Selection::all(2),
            recorder,
        )
    };
    let baseline = EvaluationRecorder::new(false, None);
    evaluate(&baseline).unwrap();
    let trace = baseline.snapshot();
    assert!(!trace.events.is_empty());
    for position in trace.injectable_positions() {
        for cause in [
            KernelFailure::Cancelled,
            KernelFailure::DeadlineExceeded,
            KernelFailure::ResourceExhausted,
        ] {
            let recorder = EvaluationRecorder::new(
                false,
                Some(Injection {
                    position,
                    cause: cause.clone(),
                }),
            );
            assert_eq!(evaluate(&recorder).unwrap_err(), cause);
            assert_eq!(recorder.snapshot().events, trace.events[..position]);
        }
    }
}

use arrow_array::FixedSizeBinaryArray;
use arrow_schema::Field;
use novarocks_scalar_types::NR_LOGICAL_TYPE_KEY;
use std::{collections::HashMap, str::FromStr};

fn required_large() -> FunctionValueType {
    FunctionValueType::try_with_logical_type(
        DataType::FixedSizeBinary(16),
        false,
        ValueLogicalType::LargeInt,
    )
    .unwrap()
}

fn convert(
    op: Conversion,
    source: &FunctionValueType,
    target: &FunctionValueType,
    argument: EvaluatedArgument<'_>,
    selection: Selection<'_>,
) -> ArrayRef {
    run(
        &prepare(op, source, target, OutputNull),
        argument,
        selection,
    )
}

fn evaluate_to_largeint(
    values: &ArrayRef,
    selection: Selection<'_>,
    policy: DecimalOverflowPolicy,
) -> (
    Vec<Option<i128>>,
    Vec<novarocks_functions::RowDataError>,
    FunctionIntrinsicRowError,
) {
    let op = match values.data_type() {
        DataType::Decimal128(..) => Decimal128LargeInt,
        DataType::Decimal256(..) => Decimal256LargeInt,
        DataType::Float32 => Float32LargeInt,
        DataType::Float64 => Float64LargeInt,
        DataType::Boolean => BooleanLargeInt,
        _ => panic!("unexpected LARGEINT input"),
    };
    let pair = prepare(op, &ty(values.data_type().clone()), &large_type(), policy);
    let mut execution = instance(&pair);
    let args = [EvaluatedArgument::Column(values)];
    let result = execution
        .evaluate_checked(selection, &args, &EvaluationRecorder::new(false, None))
        .unwrap();
    let output = result
        .values()
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .unwrap()
        .iter()
        .map(|value| value.map(|bytes| i128::from_be_bytes(bytes.try_into().unwrap())))
        .collect();
    (
        output,
        result.errors().to_vec(),
        pair.frozen().call_contract().effects().own_row_error,
    )
}
#[test]
fn signed_four_widths_extend_to_exact_signed_big_endian_largeint_without_row_errors() {
    let arrays: Vec<(ArrayRef, Vec<Option<i128>>)> = vec![
        (
            Arc::new(Int8Array::from(vec![Some(i8::MIN), None, Some(i8::MAX)])),
            vec![Some(-128), None, Some(127)],
        ),
        (
            Arc::new(Int16Array::from(vec![Some(i16::MIN), None, Some(i16::MAX)])),
            vec![Some(-32768), None, Some(32767)],
        ),
        (
            Arc::new(Int32Array::from(vec![Some(i32::MIN), None, Some(i32::MAX)])),
            vec![Some(-2147483648), None, Some(2147483647)],
        ),
        (
            Arc::new(Int64Array::from(vec![Some(i64::MIN), None, Some(i64::MAX)])),
            vec![Some(-9223372036854775808), None, Some(9223372036854775807)],
        ),
    ];
    for (array, expected) in arrays {
        let output = convert(
            SignedLargeInt,
            &FunctionValueType::new(array.data_type().clone(), true),
            &large_type(),
            EvaluatedArgument::Column(&array),
            Selection::all(3),
        );
        let output = output
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .unwrap();
        for (row, expected) in expected.into_iter().enumerate() {
            match expected {
                None => assert!(output.is_null(row)),
                Some(value) => assert_eq!(output.value(row), value.to_be_bytes()),
            }
        }
    }
}

#[test]
fn largeint_signed_range_null_and_direct_float_rounding_use_independent_expected_values() {
    let source = large(&[
        Some(i128::MIN),
        Some(-129),
        Some(-128),
        Some(127),
        Some(128),
        Some(i128::MAX),
        None,
    ]);
    let targets = [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
    ];
    for target in targets {
        let result = convert(
            LargeIntSigned,
            &large_type(),
            &FunctionValueType::new(target.clone(), true),
            EvaluatedArgument::Column(&source),
            Selection::all(7),
        );
        macro_rules! check {
            ($ty:ty) => {{
                let result = result.as_any().downcast_ref::<$ty>().unwrap();
                assert!(result.is_null(0));
                assert!(result.is_null(5));
                assert!(result.is_null(6));
                assert_eq!(i128::from(result.value(2)), -128);
                assert_eq!(i128::from(result.value(3)), 127);
                if target == DataType::Int8 {
                    assert!(result.is_null(1));
                    assert!(result.is_null(4));
                } else {
                    assert_eq!(i128::from(result.value(1)), -129);
                    assert_eq!(i128::from(result.value(4)), 128);
                }
            }};
        }
        match target {
            DataType::Int8 => check!(Int8Array),
            DataType::Int16 => check!(Int16Array),
            DataType::Int32 => check!(Int32Array),
            DataType::Int64 => check!(Int64Array),
            _ => unreachable!(),
        }
    }
    let source = large(&[
        Some(i128::MIN),
        Some(i128::MAX),
        Some((1i128 << 100) + (1i128 << 76) + 1),
        Some((1i128 << 53) + 1),
    ]);
    let f32_output = convert(
        LargeIntFloat,
        &required_large(),
        &FunctionValueType::new(DataType::Float32, false),
        EvaluatedArgument::Column(&source),
        Selection::all(4),
    );
    let f32_output = f32_output.as_any().downcast_ref::<Float32Array>().unwrap();
    assert_eq!(f32_output.value(0).to_bits(), 0xff000000);
    assert_eq!(f32_output.value(1).to_bits(), 0x7f000000);
    assert_eq!(f32_output.value(2).to_bits(), 0x71800001); // A f64 intermediate incorrectly yields 0x71800000.
    let f64_output = convert(
        LargeIntFloat,
        &required_large(),
        &FunctionValueType::new(DataType::Float64, false),
        EvaluatedArgument::Column(&source),
        Selection::all(4),
    );
    let f64_output = f64_output.as_any().downcast_ref::<Float64Array>().unwrap();
    assert_eq!(f64_output.value(0).to_bits(), 0xc7e0000000000000);
    assert_eq!(f64_output.value(1).to_bits(), 0x47e0000000000000);
    assert_eq!(f64_output.value(3).to_bits(), 0x4340000000000000);
}
#[test]
fn conversion_constant_nonzero_pool_ordinal_scalar_and_selected_column_keep_original_addresses() {
    let source_type = large_type();
    let target = FunctionValueType::new(DataType::Int64, true);
    let source = large(&[Some(999), None, Some(-71)]);
    let field = Field::new("actual", DataType::FixedSizeBinary(16), true).with_metadata(
        HashMap::from([(NR_LOGICAL_TYPE_KEY.to_owned(), "largeint".to_owned())]),
    );
    let policy = ConstantPolicy {
        max_rows: 8,
        max_array_nodes: 8,
        max_logical_elements: 64,
        max_retained_buffer_bytes: 4096,
        max_type_depth: 8,
        max_type_nodes: 64,
        max_dictionary_depth: 4,
        max_metadata_bytes: 1024,
        max_library_validation_work: 4096,
        max_library_validation_bytes: 8192,
    };
    let pool = ConstantPool::try_new(
        Arc::new(field),
        source_type.clone(),
        source.to_data(),
        policy,
        CompilePhase::FunctionSpecialization,
        &CompileRecorder::new(None),
    )
    .unwrap();
    let value = pool.value(2).unwrap();
    let rows = [1usize, 3];
    let selection = Selection::try_sparse(4, &rows).unwrap();
    let output = convert(
        LargeIntSigned,
        &source_type,
        &target,
        EvaluatedArgument::Constant(&value),
        selection,
    );
    assert_eq!(
        output
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some(-71), Some(-71)]
    );
    let scalar = source.slice(2, 1);
    let output = convert(
        LargeIntSigned,
        &source_type,
        &target,
        EvaluatedArgument::Scalar(&scalar),
        selection,
    );
    assert_eq!(
        output
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some(-71), Some(-71)]
    );
    let compact = large(&[Some(12), Some(-7)]);
    let selected = SelectedValues::try_new(
        selection,
        &DataType::FixedSizeBinary(16),
        compact,
        Box::default(),
    )
    .unwrap();
    let output = convert(
        LargeIntSigned,
        &source_type,
        &target,
        EvaluatedArgument::SelectedColumn(&selected),
        selection,
    );
    assert_eq!(
        output
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some(12), Some(-7)]
    );
}
#[test]
fn largeint_decimal256_keeps_full_signed_extremes_exact_scale_and_sparse_compact_scalar_rows() {
    let source = large_type();
    let target = FunctionValueType::new(DataType::Decimal256(41, 2), true);
    let input = large(&[Some(7), Some(i128::MAX), None, Some(i128::MIN), Some(-15)]);
    let rows = [1, 2, 3, 4];
    let selection = Selection::try_sparse(5, &rows).unwrap();
    let compact = SelectedValues::try_new(
        selection,
        source.data_type(),
        input.slice(1, 4),
        Box::default(),
    )
    .unwrap();
    let expected: ArrayRef = Arc::new(
        Decimal256Array::from(vec![
            Some(i256::from_str("17014118346046923173168730371588410572700").unwrap()),
            None,
            Some(i256::from_str("-17014118346046923173168730371588410572800").unwrap()),
            Some(i256::from_i128(-1500)),
        ])
        .with_precision_and_scale(41, 2)
        .unwrap(),
    );
    for argument in [
        EvaluatedArgument::Column(&input),
        EvaluatedArgument::SelectedColumn(&compact),
    ] {
        assert_eq!(
            convert(LargeIntDecimal, &source, &target, argument, selection).to_data(),
            expected.to_data()
        );
    }
    let scalar = input.slice(1, 1);
    let output = convert(
        LargeIntDecimal,
        &source,
        &target,
        EvaluatedArgument::Scalar(&scalar),
        Selection::all(3),
    );
    let values = output.as_any().downcast_ref::<Decimal256Array>().unwrap();
    assert_eq!(
        values.values().as_ref(),
        &[i256::from_str("17014118346046923173168730371588410572700").unwrap(); 3]
    );
    let output = convert(
        LargeIntDecimal,
        &source,
        &target,
        EvaluatedArgument::Column(&input),
        Selection::try_sparse(5, &[]).unwrap(),
    );
    assert_eq!(output.data_type(), target.data_type());
    assert!(output.is_empty());
}

#[test]
fn largeint_decimal128_enforces_all_precision_and_frozen_overflow_policy_at_selected_ordinals() {
    let target = FunctionValueType::new(DataType::Decimal128(38, 0), true);
    let input = large(&[
        Some(0),
        Some(i128::MAX),
        None,
        Some(10_i128.pow(38) - 1),
        Some(i128::MIN),
    ]);
    let rows = [1, 2, 3, 4];
    let selection = Selection::try_sparse(5, &rows).unwrap();
    let arguments = [EvaluatedArgument::Column(&input)];
    for policy in [
        DecimalOverflowPolicy::OutputNull,
        DecimalOverflowPolicy::ReportError,
    ] {
        let mut instance = instance(&prepare(LargeIntDecimal, &large_type(), &target, policy));
        let output = instance
            .evaluate_checked(selection, &arguments, &EvaluationRecorder::new(false, None))
            .unwrap();
        let expected: ArrayRef = Arc::new(
            Decimal128Array::from(vec![
                None,
                None,
                Some(99_999_999_999_999_999_999_999_999_999_999_999_999_i128),
                None,
            ])
            .with_precision_and_scale(38, 0)
            .unwrap(),
        );
        assert_eq!(output.values().to_data(), expected.to_data());
        let ordinals = output
            .errors()
            .iter()
            .map(|error| error.selected_ordinal())
            .collect::<Vec<_>>();
        assert_eq!(
            ordinals,
            if policy == DecimalOverflowPolicy::ReportError {
                vec![0, 3]
            } else {
                vec![]
            }
        );
    }
}

#[test]
fn largeint_decimal_negative_scales_preserve_integral_truncation_and_zero_extremes() {
    let source = large_type();
    let input = large(&[
        Some(-15),
        Some(-16),
        Some(15),
        Some(16),
        Some(995),
        Some(1000),
        None,
    ]);
    let target = FunctionValueType::new(DataType::Decimal128(2, -1), true);
    let output = convert(
        LargeIntDecimal,
        &source,
        &target,
        EvaluatedArgument::Column(&input),
        Selection::all(7),
    );
    let expected: ArrayRef = Arc::new(
        Decimal128Array::from(vec![
            Some(-1),
            Some(-1),
            Some(1),
            Some(1),
            Some(99),
            None,
            None,
        ])
        .with_precision_and_scale(2, -1)
        .unwrap(),
    );
    assert_eq!(output.to_data(), expected.to_data());
    let input = large(&[Some(i128::MIN), Some(i128::MAX)]);
    let target = FunctionValueType::new(DataType::Decimal128(1, -38), true);
    let output = convert(
        LargeIntDecimal,
        &source,
        &target,
        EvaluatedArgument::Column(&input),
        Selection::all(2),
    );
    let values = output.as_any().downcast_ref::<Decimal128Array>().unwrap();
    assert_eq!(values.values().as_ref(), &[-1, 1]);
    let target = FunctionValueType::new(DataType::Decimal256(1, -76), true);
    let output = convert(
        LargeIntDecimal,
        &source,
        &target,
        EvaluatedArgument::Column(&input),
        Selection::all(2),
    );
    let values = output.as_any().downcast_ref::<Decimal256Array>().unwrap();
    assert_eq!(values.values().as_ref(), &[i256::ZERO, i256::ZERO]);
}

#[test]
fn nominal_largeint_text_selected_scalar_constant_ordinal_and_null_preserve_values() {
    let source = large_type();
    let target = FunctionValueType::new(DataType::Utf8, true);
    let values = large(&[Some(999), Some(i128::MIN), None, Some(i128::MAX)]);
    let rows = [1, 2, 3];
    let selection = Selection::try_sparse(4, &rows).unwrap();
    let compact = SelectedValues::try_new(
        selection,
        source.data_type(),
        values.slice(1, 3),
        Box::default(),
    )
    .unwrap();
    let expected = StringArray::from(vec![
        Some("-170141183460469231731687303715884105728"),
        None,
        Some("170141183460469231731687303715884105727"),
    ]);
    for arg in [
        EvaluatedArgument::Column(&values),
        EvaluatedArgument::SelectedColumn(&compact),
    ] {
        assert_eq!(
            convert(LargeIntText, &source, &target, arg, selection).to_data(),
            expected.to_data()
        );
    }
    let pool = ConstantPool::try_new(
        Arc::new(source.try_to_field("actual").unwrap()),
        source.clone(),
        values.to_data(),
        ConstantPolicy {
            max_rows: 8,
            max_array_nodes: 8,
            max_logical_elements: 64,
            max_retained_buffer_bytes: 4096,
            max_type_depth: 8,
            max_type_nodes: 64,
            max_dictionary_depth: 4,
            max_metadata_bytes: 1024,
            max_library_validation_work: 4096,
            max_library_validation_bytes: 8192,
        },
        CompilePhase::FunctionSpecialization,
        &CompileRecorder::new(None),
    )
    .unwrap();
    let value = pool.value(3).unwrap();
    let scalar = values.slice(3, 1);
    for arg in [
        EvaluatedArgument::Constant(&value),
        EvaluatedArgument::Scalar(&scalar),
    ] {
        assert_eq!(
            convert(LargeIntText, &source, &target, arg, Selection::all(2)).to_data(),
            StringArray::from(vec!["170141183460469231731687303715884105727"; 2]).to_data()
        );
    }
    assert_eq!(
        convert(
            LargeIntText,
            &source,
            &target,
            EvaluatedArgument::Column(&values),
            Selection::try_sparse(4, &[]).unwrap()
        )
        .to_data(),
        StringArray::from(Vec::<Option<&str>>::new()).to_data()
    );
    let nonnull = large(&[Some(-1)]);
    assert_eq!(
        convert(
            LargeIntText,
            &required_large(),
            &FunctionValueType::new(DataType::Utf8, false),
            EvaluatedArgument::Column(&nonnull),
            Selection::all(1)
        )
        .to_data(),
        StringArray::from(vec!["-1"]).to_data()
    );
}
#[test]
fn utf8_largeint_original_parse_grammar_and_full_i128_range_are_successful_null_or_exact_values() {
    let source = FunctionValueType::new(DataType::Utf8, true);
    let target = large_type();
    // Hand-authored expected values, including numbers impossible through i64.
    let input: ArrayRef = Arc::new(StringArray::from(vec![
        Some("-"),
        Some("+"),
        Some(""),
        Some("  "),
        Some("42"),
        Some("-17"),
        Some("  9000 "),
        Some("9223372036854775808"),
        Some("170141183460469231731687303715884105727"),
        Some("-170141183460469231731687303715884105728"),
        Some("170141183460469231731687303715884105728"),
        Some("-170141183460469231731687303715884105729"),
        Some("1_000"),
        Some("1e3"),
        Some("0x10"),
        Some("--1"),
        Some("+0012"),
        Some("\u{2003}-17\u{2003}"),
        None,
    ]));
    let expected = large(&[
        None,
        None,
        None,
        None,
        Some(42),
        Some(-17),
        Some(9000),
        Some(9223372036854775808),
        Some(i128::MAX),
        Some(i128::MIN),
        None,
        None,
        None,
        None,
        None,
        None,
        Some(12),
        Some(-17),
        None,
    ]);
    for policy in [
        DecimalOverflowPolicy::OutputNull,
        DecimalOverflowPolicy::ReportError,
    ] {
        let prepared = kernel(&prepare(TextLargeInt, &source, &target, policy));
        let mut instance = ScalarEvaluationInstance::instantiate(prepared).unwrap();
        let arguments = [EvaluatedArgument::Column(&input)];
        let result = instance
            .evaluate_checked(
                Selection::all(input.len()),
                &arguments,
                &EvaluationRecorder::new(false, None),
            )
            .unwrap();
        assert!(
            result.errors().is_empty(),
            "parse failure is successful NULL, not RowData or suppressed control"
        );
        assert_eq!(result.values().to_data(), expected.to_data());
    }
}

#[test]
fn utf8_largeint_view_keeps_full_width_and_selected_nulls() {
    let source = FunctionValueType::new(DataType::Utf8View, true);
    let target = large_type();
    let input = Arc::new(arrow_array::StringViewArray::from(vec![
        Some(" 170141183460469231731687303715884105727 "),
        Some("75"),
        Some("-170141183460469231731687303715884105728"),
        Some("170141183460469231731687303715884105728"),
        None,
    ])) as ArrayRef;
    let selection = Selection::try_sparse(input.len(), &[0, 2, 3, 4]).unwrap();
    let result = convert(
        TextLargeInt,
        &source,
        &target,
        EvaluatedArgument::Column(&input),
        selection,
    );
    let expected = large(&[Some(i128::MAX), Some(i128::MIN), None, None]);
    assert_eq!(result.to_data(), expected.to_data());
}
#[test]
fn decimal128_scales_truncate_toward_zero_or_multiply_exactly() {
    let positive: ArrayRef = Arc::new(
        Decimal128Array::from(vec![Some(12345), Some(-12345), Some(-99), None])
            .with_precision_and_scale(38, 2)
            .unwrap(),
    );
    let (out, errors, effects) = evaluate_to_largeint(
        &positive,
        Selection::all(4),
        DecimalOverflowPolicy::ReportError,
    );
    assert_eq!(out, [Some(123), Some(-123), Some(0), None]);
    assert!(errors.is_empty());
    assert_eq!(effects, FunctionIntrinsicRowError::NoRowError);

    let negative: ArrayRef = Arc::new(
        Decimal128Array::from(vec![Some(89), Some(-25), Some(0), None])
            .with_precision_and_scale(36, -2)
            .unwrap(),
    );
    let (out, errors, effects) = evaluate_to_largeint(
        &negative,
        Selection::all(4),
        DecimalOverflowPolicy::ReportError,
    );
    assert_eq!(out, [Some(8900), Some(-2500), Some(0), None]);
    assert!(errors.is_empty());
    assert_eq!(effects, FunctionIntrinsicRowError::NoRowError);
}

#[test]
fn decimal256_scaled_signed_extremes_and_overflow_follow_frozen_policy() {
    let wide: ArrayRef = Arc::new(
        Decimal256Array::from(vec![
            Some(i256::from_str("17014118346046923173168730371588410572799").unwrap()),
            Some(i256::from_str("-17014118346046923173168730371588410572899").unwrap()),
            Some(i256::from_str("17014118346046923173168730371588410572800").unwrap()),
            None,
            Some(i256::from_str("-17014118346046923173168730371588410572900").unwrap()),
            Some(i256::ZERO),
        ])
        .with_precision_and_scale(43, 2)
        .unwrap(),
    );
    let rows = [0, 1, 2, 3, 4];
    let selection = Selection::try_sparse(6, &rows).unwrap();
    for policy in [
        DecimalOverflowPolicy::OutputNull,
        DecimalOverflowPolicy::ReportError,
    ] {
        let (out, errors, effects) = evaluate_to_largeint(&wide, selection, policy);
        assert_eq!(out, [Some(i128::MAX), Some(i128::MIN), None, None, None]);
        if policy == DecimalOverflowPolicy::ReportError {
            assert_eq!(effects, FunctionIntrinsicRowError::MayRaise);
            assert_eq!(errors.len(), 2);
            for (error, ordinal) in errors.iter().zip([2, 4]) {
                assert_eq!(error.reason(), DataFailureReason::NumericOutOfRange);
                assert_eq!(error.selected_ordinal(), ordinal);
            }
        } else {
            assert_eq!(effects, FunctionIntrinsicRowError::NoRowError);
            assert!(errors.is_empty());
        }
    }
}

#[test]
fn decimal_negative_scale_overflow_retains_zero_and_reports_only_overflow_rows() {
    let narrow: ArrayRef = Arc::new(
        Decimal128Array::from(vec![Some(1), Some(i128::MAX / 10 + 1), None])
            .with_precision_and_scale(38, -1)
            .unwrap(),
    );
    let wide: ArrayRef = Arc::new(
        Decimal256Array::from(vec![Some(i256::ZERO), Some(i256::ONE), None])
            .with_precision_and_scale(1, i8::MIN)
            .unwrap(),
    );
    for (input, expected) in [
        (narrow, [Some(10), None, None]),
        (wide, [Some(0), None, None]),
    ] {
        for policy in [
            DecimalOverflowPolicy::OutputNull,
            DecimalOverflowPolicy::ReportError,
        ] {
            let (out, errors, _) = evaluate_to_largeint(&input, Selection::all(3), policy);
            assert_eq!(out, expected);
            if policy == DecimalOverflowPolicy::ReportError {
                assert_eq!(errors.len(), 1);
                assert_eq!(errors[0].selected_ordinal(), 1);
                assert_eq!(errors[0].reason(), DataFailureReason::NumericOutOfRange);
            } else {
                assert!(errors.is_empty());
            }
        }
    }
}

#[test]
fn both_float_widths_truncate_and_null_nonfinite_and_unrepresentable_values() {
    let f32_values: ArrayRef = Arc::new(Float32Array::from(vec![
        Some(-7.75_f32),
        Some(7.75),
        Some(-0.75),
        Some(f32::NAN),
        Some(f32::INFINITY),
        Some(f32::NEG_INFINITY),
        Some(i128::MIN as f32),
        Some(i128::MAX as f32),
        Some(-f32::MAX),
        None,
    ]));
    let f64_values: ArrayRef = Arc::new(Float64Array::from(vec![
        Some(-7.75_f64),
        Some(7.75),
        Some(-0.75),
        Some(f64::NAN),
        Some(f64::INFINITY),
        Some(f64::NEG_INFINITY),
        Some(i128::MIN as f64),
        Some(i128::MAX as f64),
        Some(-f64::MAX),
        None,
    ]));
    for values in [f32_values, f64_values] {
        for policy in [
            DecimalOverflowPolicy::OutputNull,
            DecimalOverflowPolicy::ReportError,
        ] {
            let (out, errors, effects) = evaluate_to_largeint(&values, Selection::all(10), policy);
            assert_eq!(
                out,
                [
                    Some(-7),
                    Some(7),
                    Some(0),
                    None,
                    None,
                    None,
                    Some(i128::MIN),
                    None,
                    None,
                    None
                ],
            );
            assert!(errors.is_empty());
            assert_eq!(effects, FunctionIntrinsicRowError::NoRowError);
        }
    }
}

#[test]
fn boolean_to_largeint_keeps_zero_one_and_null() {
    let values: ArrayRef = Arc::new(BooleanArray::from(vec![Some(false), Some(true), None]));
    let (out, errors, effects) = evaluate_to_largeint(
        &values,
        Selection::all(3),
        DecimalOverflowPolicy::ReportError,
    );
    assert_eq!(out, [Some(0), Some(1), None]);
    assert!(errors.is_empty());
    assert_eq!(effects, FunctionIntrinsicRowError::NoRowError);
}

#[test]
fn operator_decimal_rounds_directly_to_the_chosen_width() {
    let midpoint_plus_one = (1_i128 << 100) + (1_i128 << 76) + 1;
    let values: ArrayRef = Arc::new(
        Decimal128Array::from(vec![midpoint_plus_one, -midpoint_plus_one])
            .with_precision_and_scale(32, 0)
            .unwrap(),
    );
    let output = convert(
        OperatorDecimalFloat,
        &ty(values.data_type().clone()),
        &ty(DataType::Float32),
        EvaluatedArgument::Column(&values),
        Selection::all(2),
    );
    let actual = output.as_any().downcast_ref::<Float32Array>().unwrap();
    assert_eq!(actual.value(0).to_bits(), 0x71800001);
    assert_eq!(actual.value(1).to_bits(), 0xf1800001);
    let values: ArrayRef = Arc::new(
        Decimal128Array::from(vec![90071992547409930_i128, 45035996273704965])
            .with_precision_and_scale(20, 1)
            .unwrap(),
    );
    let output = convert(
        OperatorDecimalFloat,
        &ty(values.data_type().clone()),
        &ty(DataType::Float64),
        EvaluatedArgument::Column(&values),
        Selection::all(2),
    );
    let actual = output.as_any().downcast_ref::<Float64Array>().unwrap();
    assert_eq!(actual.value(0).to_bits(), 0x4340000000000000);
    assert_eq!(actual.value(1).to_bits(), 0x4330000000000000);
}

#[test]
fn text_view_borrow_is_metered_once_and_opaque_refusals_are_terminal() {
    let source = ty(DataType::Utf8View);
    let values: ArrayRef = Arc::new(StringViewArray::from(vec![
        Some("abc"),
        Some("  +14 "),
        None,
        Some("-"),
        Some("888"),
    ]));
    check(
        TextLargeInt,
        &source,
        &values,
        &large_type(),
        &large(&[None, Some(14), None, None, Some(888)]),
        &[SqlNull, Value, SqlNull, SqlNull, Value],
    );
    let pair = prepare(TextLargeInt, &source, &large_type(), ReportError);
    for spelling in ["-7", "invalid"] {
        check_parse_control(&pair, spelling, &format!("{}{spelling}", " ".repeat(32768)));
    }
}

#[test]
fn decimal_error_effects_follow_the_whole_range_and_frozen_policy() {
    use FunctionIntrinsicRowError::*;
    for (target, may_overflow) in [
        (DataType::Decimal128(38, 0), true),
        (DataType::Decimal128(1, -38), false),
        (DataType::Decimal256(40, 2), true),
        (DataType::Decimal256(41, 2), false),
    ] {
        for policy in [OutputNull, ReportError] {
            let pair = prepare(LargeIntDecimal, &large_type(), &ty(target.clone()), policy);
            assert_eq!(
                pair.frozen().call_contract().effects().own_row_error,
                if may_overflow && policy == ReportError {
                    MayRaise
                } else {
                    NoRowError
                }
            );
        }
    }
}
