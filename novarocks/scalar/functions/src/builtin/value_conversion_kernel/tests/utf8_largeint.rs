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
//! Exact Utf8 -> nominal LARGEINT, preserving the original trim/i128 grammar.
use super::*;
use crate::builtin::value_conversion::{conversion_intermediate_type, resolve_value_conversion};

#[test]
fn utf8_largeint_exact_nullable_family_keeps_complete_binding_and_rejects_other_domains() {
    for nullable in [false, true] {
        let source = physical(DataType::Utf8, nullable);
        let target = large_type(true);
        let selected =
            resolve_value_conversion(&source, &target, &CompileControl::default()).unwrap();
        assert_eq!(
            selected.overload.as_str(),
            "builtin.scalar/value_domain_conversion/utf8_to_largeint_null_invalid/v1"
        );
        assert_eq!(
            selected.argument_types.as_ref(),
            &[crate::FunctionArgumentType::Value(source.clone())]
        );
        assert_eq!(
            selected.result_type,
            crate::FunctionResultType::Scalar(target.clone())
        );
        assert_eq!(
            conversion_intermediate_type(&source, &target).unwrap(),
            Some(target)
        );
        assert!(
            resolve_value_conversion(&source, &large_type(false), &CompileControl::default())
                .is_err()
        );
    }
    let utf8 = physical(DataType::Utf8, true);
    let large = large_type(true);
    for source in [
        physical(DataType::LargeUtf8, true),
        physical(DataType::FixedSizeBinary(16), true),
        FunctionValueType::try_with_logical_type(
            DataType::LargeBinary,
            true,
            ValueLogicalType::Json,
        )
        .unwrap(),
        FunctionValueType::try_with_logical_type(
            DataType::FixedSizeBinary(16),
            true,
            ValueLogicalType::Uuid,
        )
        .unwrap(),
    ] {
        assert!(resolve_value_conversion(&source, &large, &CompileControl::default()).is_err());
    }
    for target in [
        physical(DataType::FixedSizeBinary(16), true),
        FunctionValueType::try_with_logical_type(
            DataType::FixedSizeBinary(16),
            true,
            ValueLogicalType::Uuid,
        )
        .unwrap(),
        FunctionValueType::try_with_logical_type(
            DataType::LargeBinary,
            true,
            ValueLogicalType::Json,
        )
        .unwrap(),
    ] {
        assert!(resolve_value_conversion(&utf8, &target, &CompileControl::default()).is_err());
    }
}

#[test]
fn utf8_largeint_original_parse_grammar_and_full_i128_range_are_successful_null_or_exact_values() {
    let source = physical(DataType::Utf8, true);
    let target = large_type(true);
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
        let prepared = super::super::super::value_conversion_owner::prepared_for_test_with_policy(
            &source, &target, policy,
        )
        .unwrap();
        let mut instance = ScalarEvaluationInstance::instantiate(prepared).unwrap();
        let arguments = [EvaluatedArgument::Column(&input)];
        let result = instance
            .evaluate(Selection::all(input.len()), &arguments, &Control::default())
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
    let source = physical(DataType::Utf8View, true);
    let target = large_type(true);
    let input = Arc::new(arrow_array::StringViewArray::from(vec![
        Some(" 170141183460469231731687303715884105727 "),
        Some("75"),
        Some("-170141183460469231731687303715884105728"),
        Some("170141183460469231731687303715884105728"),
        None,
    ])) as ArrayRef;
    let selection = Selection::try_sparse(input.len(), &[0, 2, 3, 4]).unwrap();
    let result = run(
        &source,
        &target,
        EvaluatedArgument::Column(&input),
        selection,
    );
    let expected = large(&[Some(i128::MAX), Some(i128::MIN), None, None]);
    assert_eq!(result.to_data(), expected.to_data());
}
