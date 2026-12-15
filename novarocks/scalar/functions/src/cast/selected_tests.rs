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
use crate::{ConstantPolicy, ConstantPool, KernelDiagnostic, SelectedValues, Selection};
use arrow_array::{ArrayRef, Time64MicrosecondArray};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Default)]
struct Control {
    calls: Mutex<Vec<u32>>,
    refusal: Option<(usize, KernelFailure)>,
}
impl KernelEvaluationControl for Control {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        assert!(units <= crate::MAX_UNOBSERVED_KERNEL_WORK);
        let mut calls = self.calls.lock().unwrap();
        let at = calls.len();
        if let Some((stop, _)) = &self.refusal {
            assert!(at <= *stop, "callback after the original refusal");
        }
        calls.push(units);
        if let Some((stop, cause)) = &self.refusal
            && at == *stop
        {
            return Err(cause.clone());
        }
        Ok(())
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("selected CAST never waits")
    }
}
fn ty(carrier: DataType) -> FunctionValueType {
    FunctionValueType::from_legacy_declared_projection(carrier, true)
}
fn prepare(
    source: DataType,
    target: DataType,
    policy: DecimalOverflowPolicy,
    allow: bool,
) -> PreparedCastRecipe {
    PreparedCastRecipe::try_new(
        CastOperation::Carrier,
        &ty(source),
        &ty(target),
        policy,
        allow,
        None,
        crate::binding_test_control(),
    )
    .unwrap()
}
fn same(actual: &SelectedValues<'_>, expected: &ArrayRef) {
    assert_eq!(actual.values().data_type(), expected.data_type());
    assert_eq!(actual.values().to_data(), expected.to_data());
}
fn policies() -> [DecimalOverflowPolicy; 2] {
    [
        DecimalOverflowPolicy::OutputNull,
        DecimalOverflowPolicy::ReportError,
    ]
}

#[test]
fn ordinary_byte_views_preserve_selected_values_and_nulls_in_trino_cast() {
    use arrow_array::{BinaryViewArray, StringViewArray};
    use novarocks_scalar_types::TrinoCastMode;

    let strings = [Some("unselected"), None, Some("a retained long string")];
    let bytes = [Some(&b"unused"[..]), None, Some(&b"payload \xff"[..])];
    let fixtures: [(ArrayRef, ArrayRef); 2] = [
        (
            Arc::new(StringArray::from(strings.to_vec())),
            Arc::new(StringViewArray::from(vec![None, strings[2]])),
        ),
        (
            Arc::new(BinaryArray::from(bytes.to_vec())),
            Arc::new(BinaryViewArray::from_iter([None, bytes[2]])),
        ),
    ];
    let control = crate::binding_test_control();
    for (input, expected) in fixtures {
        let source = ty(input.data_type().clone());
        let target = ty(expected.data_type().clone());
        let reverse = PreparedCastRecipe::try_new(
            CastOperation::Carrier,
            &target,
            &source,
            DecimalOverflowPolicy::OutputNull,
            false,
            None,
            control,
        )
        .unwrap();
        let restored = reverse
            .evaluate_selected(
                EvaluatedArgument::Column(&expected),
                Selection::all(expected.len()),
                &[],
                &Control::default(),
            )
            .unwrap();
        same(&restored, &input.slice(1, 2));
        assert!(restored.errors().is_empty());
        let rows = [1, 2];
        let selection = Selection::try_sparse(input.len(), &rows).unwrap();
        for mode in [TrinoCastMode::Implicit, TrinoCastMode::Explicit] {
            let recipe =
                PreparedCastRecipe::try_new_trino(&source, &target, mode, control).unwrap();
            let actual = recipe
                .evaluate_selected(
                    EvaluatedArgument::Column(&input),
                    selection,
                    &[],
                    &Control::default(),
                )
                .unwrap();
            same(&actual, &expected);
            assert!(actual.errors().is_empty());
        }
    }
}

#[test]
fn selected_scalar_result_author_keeps_independent_numeric_text_decimal_and_time_values() {
    let fixtures: Vec<(ArrayRef, ArrayRef)> = vec![
        (
            Arc::new(Int64Array::from(vec![
                Some(-129),
                Some(-7),
                None,
                Some(256),
                Some(127),
            ])),
            Arc::new(Int8Array::from(vec![None, Some(-7), None, None, Some(127)])),
        ),
        (
            Arc::new(Int64Array::from(vec![Some(12), Some(-3), None])),
            Arc::new(Float64Array::from(vec![Some(12.0), Some(-3.0), None])),
        ),
        (
            Arc::new(Float64Array::from(vec![Some(1.5), None, Some(-2.0)])),
            Arc::new(Float32Array::from(vec![Some(1.5), None, Some(-2.0)])),
        ),
        (
            Arc::new(UInt64Array::from(vec![Some(7), None, Some(255)])),
            Arc::new(UInt8Array::from(vec![Some(7), None, Some(255)])),
        ),
        (
            Arc::new(Int32Array::from(vec![Some(0), None, Some(-1)])),
            Arc::new(BooleanArray::from(vec![Some(false), None, Some(true)])),
        ),
        // Existing text-to-integer invalid input is a successful NULL under
        // these policies. Extraction does not introduce strict CAST semantics.
        (
            Arc::new(StringArray::from(vec![
                Some("17"),
                Some("bad"),
                None,
                Some("-9"),
            ])),
            Arc::new(Int64Array::from(vec![Some(17), None, None, Some(-9)])),
        ),
        (
            Arc::new(Int64Array::from(vec![Some(12), Some(-3), None])),
            Arc::new(StringArray::from(vec![Some("12"), Some("-3"), None])),
        ),
        (
            Arc::new(Int64Array::from(vec![Some(12), Some(-3), None])),
            Arc::new(
                Decimal128Array::from(vec![Some(1200), Some(-300), None])
                    .with_precision_and_scale(8, 2)
                    .unwrap(),
            ),
        ),
        (
            Arc::new(Date32Array::from(vec![Some(-1), None, Some(1)])),
            Arc::new(TimestampMicrosecondArray::from(vec![
                Some(-86_400_000_000),
                None,
                Some(86_400_000_000),
            ])),
        ),
        (
            Arc::new(TimestampSecondArray::from(vec![Some(-1), None, Some(2)])),
            Arc::new(TimestampMicrosecondArray::from(vec![
                Some(-1_000_000),
                None,
                Some(2_000_000),
            ])),
        ),
        (
            Arc::new(StringArray::from(vec![
                Some("01:02:03"),
                None,
                Some("00:00:00"),
            ])),
            Arc::new(Time64MicrosecondArray::from(vec![
                Some(3_723_000_000),
                None,
                Some(0),
            ])),
        ),
    ];
    for (input, expected) in fixtures {
        for policy in policies() {
            for allow in [false, true] {
                let recipe = prepare(
                    input.data_type().clone(),
                    expected.data_type().clone(),
                    policy,
                    allow,
                );
                assert_eq!(recipe.source_type(), &ty(input.data_type().clone()));
                assert_eq!(recipe.result_type(), &ty(expected.data_type().clone()));
                assert_eq!(recipe.policy(), policy);
                assert_eq!(recipe.allow_throw_exception(), allow);
                let actual = recipe
                    .evaluate_selected(
                        EvaluatedArgument::Column(&input),
                        Selection::all(input.len()),
                        &[],
                        &Control::default(),
                    )
                    .unwrap();
                same(&actual, &expected);
                assert!(actual.errors().is_empty());
            }
        }
    }
}

#[test]
fn selected_scalar_result_author_keeps_sparse_zero_selection_and_nonzero_constant_ordinal() {
    let input: ArrayRef = Arc::new(Int64Array::from(vec![Some(11), None, Some(256), Some(-7)]));
    let recipe = prepare(
        DataType::Int64,
        DataType::Float64,
        DecimalOverflowPolicy::ReportError,
        false,
    );
    let rows = [1, 3];
    let selection = Selection::try_sparse(4, &rows).unwrap();
    let actual = recipe
        .evaluate_selected(
            EvaluatedArgument::Column(&input),
            selection,
            &[],
            &Control::default(),
        )
        .unwrap();
    let expected: ArrayRef = Arc::new(Float64Array::from(vec![None, Some(-7.0)]));
    same(&actual, &expected);
    assert_eq!(actual.selection().iter().collect::<Vec<_>>(), rows);
    let empty = Selection::try_sparse(4, &[]).unwrap();
    let actual = recipe
        .evaluate_selected(
            EvaluatedArgument::Column(&input),
            empty,
            &[],
            &Control::default(),
        )
        .unwrap();
    let expected: ArrayRef = Arc::new(Float64Array::from(Vec::<Option<f64>>::new()));
    same(&actual, &expected);
    assert!(actual.errors().is_empty());

    let source = ty(DataType::Int64);
    let pool = ConstantPool::try_new(
        Arc::new(source.try_to_field("actual-pool").unwrap()),
        source,
        input.to_data(),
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
        CompilePhase::Validate,
        crate::binding_test_control(),
    )
    .unwrap();
    let constant = pool.value(2).unwrap();
    assert_eq!(constant.ordinal(), 2);
    let actual = recipe
        .evaluate_selected(
            EvaluatedArgument::Constant(&constant),
            selection,
            &[],
            &Control::default(),
        )
        .unwrap();
    let expected: ArrayRef = Arc::new(Float64Array::from(vec![Some(256.0), Some(256.0)]));
    same(&actual, &expected);
    let scalar = input.slice(3, 1);
    let actual = recipe
        .evaluate_selected(
            EvaluatedArgument::Scalar(&scalar),
            selection,
            &[],
            &Control::default(),
        )
        .unwrap();
    let expected: ArrayRef = Arc::new(Float64Array::from(vec![Some(-7.0), Some(-7.0)]));
    same(&actual, &expected);
}

#[test]
fn selected_scalar_result_author_keeps_original_inherited_and_decimal_error_ordinals() {
    let rows = [1, 3, 4];
    let selection = Selection::try_sparse(5, &rows).unwrap();
    let input: ArrayRef = Arc::new(Float64Array::from(vec![None, Some(9999.0), Some(12.5)]));
    let original_error = RowDataError::with_reason(
        0,
        crate::DataFailureReason::DivisionByZero,
        "original input failure",
    );
    let selected = SelectedValues::try_new(
        selection,
        &DataType::Float64,
        input,
        vec![original_error.clone()].into_boxed_slice(),
    )
    .unwrap();
    for policy in policies() {
        let recipe = prepare(DataType::Float64, DataType::Decimal128(3, 1), policy, false);
        let actual = recipe
            .evaluate_selected(
                EvaluatedArgument::SelectedColumn(&selected),
                selection,
                selected.errors(),
                &Control::default(),
            )
            .unwrap();
        let expected: ArrayRef = Arc::new(
            Decimal128Array::from(vec![None, None, Some(125)])
                .with_precision_and_scale(3, 1)
                .unwrap(),
        );
        same(&actual, &expected);
        let mut expected_errors = vec![original_error.clone()];
        if policy == DecimalOverflowPolicy::ReportError {
            expected_errors.push(RowDataError::new(
                1,
                "Expr evaluate meet error: The numeric type cast involving decimal overflows",
            ));
        }
        assert_eq!(actual.errors(), expected_errors.as_slice());
        assert_eq!(actual.selection().iter().collect::<Vec<_>>(), rows);
        // Matching diagnostic text does not grant custody of another journal.
        let foreign_errors = selected.errors().to_vec();
        assert!(matches!(
            recipe.evaluate_selected(
                EvaluatedArgument::SelectedColumn(&selected),
                selection,
                &foreign_errors,
                &Control::default()
            ),
            Err(KernelFailure::InvalidProgram(_))
        ));
        let foreign_rows = [0, 2, 4];
        let foreign = Selection::try_sparse(5, &foreign_rows).unwrap();
        assert!(matches!(
            recipe.evaluate_selected(
                EvaluatedArgument::SelectedColumn(&selected),
                foreign,
                selected.errors(),
                &Control::default()
            ),
            Err(KernelFailure::InvalidProgram(_))
        ));
    }
}

#[test]
fn selected_scalar_result_author_preserves_each_original_control_refusal_without_footer() {
    let rows = [1, 3];
    let selection = Selection::try_sparse(4, &rows).unwrap();
    let input: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), Some(2), None, Some(-9)]));
    let recipe = prepare(
        DataType::Int64,
        DataType::Utf8,
        DecimalOverflowPolicy::ReportError,
        true,
    );
    let complete = Control::default();
    let output = recipe
        .evaluate_selected(EvaluatedArgument::Column(&input), selection, &[], &complete)
        .unwrap();
    let expected: ArrayRef = Arc::new(StringArray::from(vec![Some("2"), Some("-9")]));
    same(&output, &expected);
    let callbacks = complete.calls.lock().unwrap().len();
    assert!(callbacks > 4);
    for cause in [
        KernelFailure::Cancelled,
        KernelFailure::DeadlineExceeded,
        KernelFailure::ResourceExhausted,
        invalid("original invalid cause"),
        internal("original internal cause"),
        KernelFailure::Operational(KernelDiagnostic::new("original external operation")),
        KernelFailure::InstanceFailed,
    ] {
        for stop in 0..callbacks {
            let control = Control {
                calls: Mutex::default(),
                refusal: Some((stop, cause.clone())),
            };
            assert_eq!(
                recipe
                    .evaluate_selected(EvaluatedArgument::Column(&input), selection, &[], &control)
                    .unwrap_err(),
                cause.clone()
            );
            assert_eq!(control.calls.lock().unwrap().len(), stop + 1);
        }
    }
}

#[test]
fn selected_scalar_result_author_refuses_foreign_argument_shape_and_frozen_type() {
    let recipe = prepare(
        DataType::Int64,
        DataType::Float64,
        DecimalOverflowPolicy::OutputNull,
        false,
    );
    let selection = Selection::all(2);
    let short: ArrayRef = Arc::new(Int64Array::from(vec![Some(7)]));
    let shape_error = recipe
        .evaluate_selected(
            EvaluatedArgument::Column(&short),
            selection,
            &[],
            &Control::default(),
        )
        .unwrap_err();
    crate::kernel_control::test_contract::exact(
        &shape_error,
        crate::EvaluationContractError::ArgumentLength,
    );
    let foreign: ArrayRef = Arc::new(Int32Array::from(vec![Some(7), Some(8)]));
    assert!(matches!(
        recipe.evaluate_selected(
            EvaluatedArgument::Column(&foreign),
            selection,
            &[],
            &Control::default()
        ),
        Err(KernelFailure::InvalidProgram(_))
    ));
    let inherited = [RowDataError::new(0, "not from this column")];
    assert!(matches!(
        recipe.evaluate_selected(
            EvaluatedArgument::Scalar(&short),
            selection,
            &inherited,
            &Control::default()
        ),
        Err(KernelFailure::InvalidProgram(_))
    ));
}

#[test]
fn unified_selected_port_keeps_the_existing_selected_array_body() {
    let input: ArrayRef = Arc::new(arrow_array::LargeStringArray::from(vec![
        Some("字"),
        None,
        Some("x"),
    ]));
    let recipe = prepare(
        DataType::LargeUtf8,
        DataType::Utf8,
        DecimalOverflowPolicy::ReportError,
        false,
    );
    assert!(recipe.uses_selected_array());
    let actual = recipe
        .evaluate_selected(
            EvaluatedArgument::Column(&input),
            Selection::all(3),
            &[],
            &Control::default(),
        )
        .unwrap();
    let expected: ArrayRef = Arc::new(StringArray::from(vec![Some("字"), None, Some("x")]));
    same(&actual, &expected);
    assert!(actual.errors().is_empty());
}

#[test]
fn explicit_cast_to_ordinary_view_uses_the_original_selected_text_backing() {
    use arrow_array::StringViewArray;

    let source: ArrayRef = Arc::new(StringArray::from(vec![
        Some("not selected"),
        Some("Brighton Marina field"),
        None,
    ]));
    let recipe = PreparedCastRecipe::try_new_trino(
        &ty(DataType::Utf8),
        &ty(DataType::Utf8View),
        TrinoCastMode::Explicit,
        crate::binding_test_control(),
    )
    .unwrap();
    let selection = Selection::try_sparse(source.len(), &[1, 2]).unwrap();
    let result = recipe
        .evaluate_selected(
            EvaluatedArgument::Column(&source),
            selection,
            &[],
            &Control::default(),
        )
        .unwrap();
    let input = source.as_any().downcast_ref::<StringArray>().unwrap();
    let output = result
        .values()
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    assert_eq!(
        output.iter().collect::<Vec<_>>(),
        [Some("Brighton Marina field"), None]
    );
    assert_eq!(output.value(0).as_ptr(), input.value(1).as_ptr());
    assert!(result.errors().is_empty());

    let render = PreparedCastRecipe::try_new_trino(
        &ty(DataType::Int64),
        &ty(DataType::Utf8View),
        TrinoCastMode::Explicit,
        crate::binding_test_control(),
    )
    .unwrap();
    let integer: ArrayRef = Arc::new(Int64Array::from(vec![Some(i64::MAX), None]));
    let output = render
        .evaluate_selected(
            EvaluatedArgument::Column(&integer),
            Selection::all(2),
            &[],
            &Control::default(),
        )
        .unwrap();
    assert_eq!(
        output
            .values()
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        [Some("9223372036854775807"), None],
    );
}

mod view_cast_regressions {
    use super::*;
    use arrow_array::{BinaryViewArray, Int64Array, StringViewArray};
    use novarocks_scalar_types::{
        CharacterKind, CharacterType, ValueKind, ValueLayout, ValueTypeRef,
        ValueTypeStorageLifetime,
    };

    fn prepare_explicit(
        source: &FunctionValueType,
        target: &FunctionValueType,
    ) -> PreparedCastRecipe {
        PreparedCastRecipe::try_new_trino(
            source,
            target,
            TrinoCastMode::Explicit,
            crate::binding_test_control(),
        )
        .unwrap()
    }

    fn bounded_character(
        kind: CharacterKind,
        length: u32,
        carrier: &DataType,
    ) -> FunctionValueType {
        let storage = ValueTypeStorageLifetime::pure();
        let semantics = ValueTypeRef::try_new(
            ValueKind::BoundedCharacter(CharacterType::new(kind, length).unwrap()),
            true,
            storage.clone(),
        )
        .unwrap();
        let layout = ValueLayout::try_new(carrier, storage).unwrap();
        FunctionValueType::try_from_value(semantics, layout).unwrap()
    }

    #[test]
    fn varchar_cast_shares_selected_utf8_as_binary_view() {
        let text = "a selected 字节 payload";
        for source in [
            Arc::new(StringArray::from(vec![
                Some("unselected"),
                None,
                Some(text),
            ])) as ArrayRef,
            Arc::new(StringViewArray::from(vec![
                Some("unselected"),
                None,
                Some(text),
            ])) as ArrayRef,
        ] {
            let ty = ty(source.data_type().clone());
            let recipe = prepare_explicit(&ty, &FunctionValueType::new(DataType::BinaryView, true));
            assert!(!recipe.static_own_effects().may_raise_row_error);
            let selection = Selection::try_sparse(3, &[1, 2]).unwrap();
            let result = recipe
                .evaluate_selected(
                    EvaluatedArgument::Column(&source),
                    selection,
                    &[],
                    &Control::default(),
                )
                .unwrap();
            assert!(result.errors().is_empty());
            let data = result
                .values()
                .as_any()
                .downcast_ref::<BinaryViewArray>()
                .unwrap();
            assert_eq!(
                data.iter().collect::<Vec<_>>(),
                [None, Some(text.as_bytes())]
            );
            let original = match source.data_type() {
                DataType::Utf8 => source
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .value(2),
                DataType::Utf8View => source
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap()
                    .value(2),
                _ => unreachable!(),
            };
            assert_eq!(data.value(1).as_ptr(), original.as_ptr());
        }
    }

    #[test]
    fn bounded_integer_rendering_keeps_the_exact_row_error_boundary() {
        let input: ArrayRef = Arc::new(Int64Array::from(vec![i64::MIN]));
        let source = ty(DataType::Int64);
        for (length, may_raise) in [(19, true), (20, false)] {
            let target = bounded_character(CharacterKind::Varchar, length, &DataType::Utf8View);
            let recipe = prepare_explicit(&source, &target);
            assert_eq!(recipe.static_own_effects().may_raise_row_error, may_raise);
            let result = recipe
                .evaluate_selected(
                    EvaluatedArgument::Column(&input),
                    Selection::all(1),
                    &[],
                    &Control::default(),
                )
                .unwrap();
            if may_raise {
                assert_eq!(result.errors().len(), 1);
            } else {
                assert!(result.errors().is_empty());
                let values = result
                    .values()
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap();
                assert_eq!(values.value(0), "-9223372036854775808");
            }
        }
    }

    #[test]
    fn bounded_varchar_literal_can_cast_to_binary_view() {
        let input: ArrayRef = Arc::new(StringViewArray::from(vec!["s"]));
        let source = bounded_character(CharacterKind::Varchar, 1, input.data_type());
        let target = FunctionValueType::new(DataType::BinaryView, true);
        let result = prepare_explicit(&source, &target)
            .evaluate_selected(
                EvaluatedArgument::Column(&input),
                Selection::all(1),
                &[],
                &Control::default(),
            )
            .unwrap();
        assert!(result.errors().is_empty());
        assert_eq!(
            result
                .values()
                .as_any()
                .downcast_ref::<BinaryViewArray>()
                .unwrap()
                .value(0),
            b"s"
        );
    }

    #[test]
    fn large_utf8_remains_unsupported_for_binary_targets() {
        let source = ty(DataType::LargeUtf8);
        for carrier in [DataType::Binary, DataType::BinaryView] {
            let target = FunctionValueType::new(carrier, true);
            assert_eq!(
                PreparedCastRecipe::try_new_trino(
                    &source,
                    &target,
                    TrinoCastMode::Explicit,
                    crate::binding_test_control(),
                ),
                Err(CastPrepareError::Unsupported)
            );
        }
    }

    #[test]
    fn char_to_binary_view_preserves_codepoint_padding_and_nulls() {
        for source in [
            Arc::new(StringArray::from(vec![Some("ignored"), Some("é中"), None])) as ArrayRef,
            Arc::new(StringViewArray::from(vec![
                Some("ignored"),
                Some("é中"),
                None,
            ])) as ArrayRef,
        ] {
            let typed_source = bounded_character(CharacterKind::Char, 16, source.data_type());
            let selection = Selection::try_sparse(3, &[1, 2]).unwrap();
            for carrier in [DataType::Binary, DataType::BinaryView] {
                let target = FunctionValueType::new(carrier.clone(), true);
                let recipe = prepare_explicit(&typed_source, &target);
                assert!(!recipe.static_own_effects().may_raise_row_error);
                let result = recipe
                    .evaluate_selected(
                        EvaluatedArgument::Column(&source),
                        selection,
                        &[],
                        &Control::default(),
                    )
                    .unwrap();
                assert_eq!(result.values().data_type(), &carrier);
                assert!(result.errors().is_empty());
                let bytes = if let Some(data) =
                    result.values().as_any().downcast_ref::<BinaryViewArray>()
                {
                    data.iter().collect::<Vec<_>>()
                } else {
                    result
                        .values()
                        .as_any()
                        .downcast_ref::<BinaryArray>()
                        .unwrap()
                        .iter()
                        .collect()
                };
                assert_eq!(bytes, [Some("é中              ".as_bytes()), None]);
            }
        }
    }

    #[test]
    fn nominal_uuid_cast_round_trips_binary_view_and_keeps_wrong_width_as_row_data() {
        let bytes = *b"0123456789ABCDEF";
        let uuid = FunctionValueType::try_with_logical_type(
            DataType::FixedSizeBinary(16),
            true,
            ValueLogicalType::Uuid,
        )
        .unwrap();
        let binary = FunctionValueType::new(DataType::BinaryView, true);
        let rows: ArrayRef = Arc::new(BinaryViewArray::from_iter([
            Some(b"ignored invalid value".as_slice()),
            None,
            Some(b"x".as_slice()),
            Some(bytes.as_slice()),
        ]));
        let selection = Selection::try_sparse(4, &[1, 2, 3]).unwrap();
        let recipe = prepare_explicit(&binary, &uuid);
        assert!(recipe.static_own_effects().may_raise_row_error);
        let result = recipe
            .evaluate_selected(
                EvaluatedArgument::Column(&rows),
                selection,
                &[],
                &Control::default(),
            )
            .unwrap();
        let values = result
            .values()
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .unwrap();
        assert_eq!(
            values.iter().collect::<Vec<_>>(),
            [None, None, Some(bytes.as_slice())]
        );
        let [error] = result.errors() else {
            panic!("only the selected 1-byte value must fail");
        };
        assert_eq!(error.selected_ordinal(), 1);
        assert_eq!(
            error.reason(),
            crate::DataFailureReason::Domain(
                novarocks_function_types::kernel_failure::INVALID_CAST_ARGUMENT
            )
        );

        let reverse = prepare_explicit(&uuid, &binary);
        assert!(!reverse.static_own_effects().may_raise_row_error);
        let output = reverse
            .evaluate_selected(
                EvaluatedArgument::Column(result.values()),
                Selection::all(3),
                &[],
                &Control::default(),
            )
            .unwrap();
        let views = output
            .values()
            .as_any()
            .downcast_ref::<BinaryViewArray>()
            .unwrap();
        assert_eq!(
            views.iter().collect::<Vec<_>>(),
            [None, None, Some(bytes.as_slice())]
        );
        assert!(output.errors().is_empty());

        assert_eq!(
            PreparedCastRecipe::try_new_trino(
                &binary,
                &uuid,
                TrinoCastMode::Implicit,
                crate::binding_test_control(),
            ),
            Err(CastPrepareError::Illegal)
        );
        assert_eq!(
            PreparedCastRecipe::try_new_trino(
                &binary,
                &FunctionValueType::new(DataType::FixedSizeBinary(16), true),
                TrinoCastMode::Explicit,
                crate::binding_test_control(),
            ),
            Err(CastPrepareError::Illegal)
        );
    }
}
