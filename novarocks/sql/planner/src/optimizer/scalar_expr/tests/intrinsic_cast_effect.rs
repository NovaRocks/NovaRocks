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

use super::super::*;
use arrow::datatypes::{Field, TimeUnit};
use novarocks_scalar_types::DecimalOverflowPolicy;
use std::sync::Arc;

#[test]
fn lawful_temporal_and_cast_mode_errors_are_independent_of_decimal_null_policy() {
    use novarocks_scalar_types::TrinoCastMode;
    for (source, target, mode, expected) in [
        (
            DataType::Date32,
            DataType::Utf8,
            TrinoCastMode::Explicit,
            true,
        ),
        (
            DataType::Float64,
            DataType::Int8,
            TrinoCastMode::Explicit,
            true,
        ),
        (DataType::Utf8, DataType::Int64, TrinoCastMode::Try, false),
        (
            DataType::Int64,
            DataType::Float64,
            TrinoCastMode::Explicit,
            false,
        ),
        (
            DataType::Date32,
            DataType::Date32,
            TrinoCastMode::Explicit,
            false,
        ),
    ] {
        let mut arena = ScalarArena::new();
        let child = arena.intern(
            ScalarNode::ColumnRef(ColumnId(1)),
            novarocks_scalar_types::FunctionValueType::new(source.clone(), true),
        );
        for policy in [
            DecimalOverflowPolicy::OutputNull,
            DecimalOverflowPolicy::ReportError,
        ] {
            let cast = arena.intern(
                ScalarNode::Cast {
                    cast_mode: Some(mode),
                    child,
                    target: target.clone(),
                    decimal_overflow_policy: policy,
                },
                novarocks_scalar_types::FunctionValueType::new(target.clone(), true),
            );
            assert_eq!(
                arena.effects(cast).may_raise_data(),
                expected,
                "{source:?} to {target:?} in {mode:?}"
            );
        }
    }
}

#[test]
fn capped_decimal_coercion_keeps_implicit_row_errors_visible() {
    use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionValueType, TrinoCastMode};

    let list = |ty| DataType::List(Arc::new(Field::new("item", ty, true)));
    for (source, target, expected) in [
        (
            DataType::Decimal128(38, 0),
            DataType::Decimal128(38, 38),
            true,
        ),
        (
            list(DataType::Int64),
            list(DataType::Decimal128(38, 38)),
            true,
        ),
        (
            DataType::Date32,
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        ),
        (
            DataType::Decimal128(7, 2),
            DataType::Decimal128(12, 2),
            false,
        ),
        (
            DataType::Decimal128(10, 0),
            DataType::Decimal128(12, 2),
            false,
        ),
        (DataType::Int32, DataType::Decimal128(12, 2), false),
        (
            list(DataType::Decimal128(10, 0)),
            list(DataType::Decimal128(12, 2)),
            false,
        ),
        (DataType::Int32, DataType::Int64, false),
    ] {
        let mut arena = ScalarArena::new();
        let child = arena.intern(
            ScalarNode::ColumnRef(ColumnId(1)),
            FunctionValueType::new(source, false),
        );
        let cast = arena.intern(
            ScalarNode::Cast {
                child,
                target: target.clone(),
                cast_mode: Some(TrinoCastMode::Implicit),
                decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
            },
            FunctionValueType::new(target, false),
        );
        assert_eq!(arena.effects(cast).may_raise_data(), expected);
    }
}

#[test]
fn explicit_signed_cast_totality_requires_full_declared_domain() {
    use novarocks_scalar_types::{FunctionValueType, TrinoCastMode};

    let query = crate::analysis::scalar_effects::ScalarEffectQuery {
        functions: None,
        control: crate::optimizer::test_optimizer_control(),
    };
    for (source, target, expected) in [
        (DataType::Int8, DataType::Decimal128(3, 0), false),
        (DataType::Int16, DataType::Decimal128(5, 0), false),
        (DataType::Int32, DataType::Decimal128(10, 0), false),
        (DataType::Int64, DataType::Decimal128(19, 0), false),
        (DataType::Int32, DataType::Utf8, false),
        (DataType::Int64, DataType::Utf8, false),
        (DataType::Utf8, DataType::Int64, true),
        (DataType::Int32, DataType::Decimal128(9, 0), true),
        (DataType::Int32, DataType::Decimal128(12, 2), false),
        (DataType::Int32, DataType::Decimal128(11, 2), true),
        (
            DataType::Decimal128(10, 2),
            DataType::Decimal128(10, 0),
            false,
        ),
        (
            DataType::Decimal128(10, 2),
            DataType::Decimal128(8, 0),
            true,
        ),
        (DataType::Float64, DataType::Decimal128(38, 0), true),
    ] {
        let source = FunctionValueType::new(source, true);
        let target = FunctionValueType::new(target, true);
        assert_eq!(
            query
                .cast(&source, &target, Some(TrinoCastMode::Explicit))
                .unwrap()
                .may_raise_data(),
            expected,
            "{source:?} to {target:?}"
        );
    }
}

#[test]
fn recursive_cast_effects_preserve_the_original_nested_conversion_and_catch() {
    use novarocks_scalar_types::{FunctionValueType, TrinoCastMode};
    let query = crate::analysis::scalar_effects::ScalarEffectQuery {
        functions: None,
        control: crate::optimizer::test_optimizer_control(),
    };
    let list =
        |ty| FunctionValueType::new(DataType::List(Arc::new(Field::new("item", ty, true))), true);
    let pairs = [
        (list(DataType::Int64), list(DataType::Float64), false),
        (list(DataType::Utf8), list(DataType::Utf8), false),
        (list(DataType::Utf8), list(DataType::Int64), true),
        (list(DataType::Float64), list(DataType::Int8), true),
    ];
    for (source, result, raises) in pairs {
        assert_eq!(
            query
                .cast(&source, &result, Some(TrinoCastMode::Explicit))
                .unwrap()
                .may_raise_data(),
            raises,
        );
        assert!(
            !query
                .cast(&source, &result, Some(TrinoCastMode::Try))
                .unwrap()
                .may_raise_data()
        );
    }
}

#[test]
fn selected_decimal_arithmetic_preserves_row_error_effect_under_both_session_policies() {
    use novarocks_scalar_types::DecimalOverflowPolicy::{OutputNull, ReportError};
    let mut arena = ScalarArena::new();
    for dtype in [DataType::Decimal128(38, 0), DataType::Float64] {
        let left = arena.intern(
            ScalarNode::ColumnRef(ColumnId(51)),
            novarocks_scalar_types::FunctionValueType::new(dtype.clone(), true),
        );
        let right = arena.intern(
            ScalarNode::ColumnRef(ColumnId(52)),
            novarocks_scalar_types::FunctionValueType::new(dtype.clone(), true),
        );
        for op in [
            crate::common::BinOp::Add,
            crate::common::BinOp::Sub,
            crate::common::BinOp::Mul,
            crate::common::BinOp::Div,
            crate::common::BinOp::Mod,
        ] {
            for policy in [OutputNull, ReportError] {
                let expr = arena.test_intern_operator(op, left, right, policy);
                assert_eq!(
                    arena.effects(expr).may_raise_data(),
                    matches!(dtype, DataType::Decimal128(..)),
                    "{dtype:?}/{op:?}/{policy:?}"
                );
                assert!(!arena.effects(expr).expression.value_stability.is_volatile());
            }
        }
    }
}

#[test]
fn implicit_decimal_cast_effect_distinguishes_proven_same_scale_widening() {
    use novarocks_scalar_types::DecimalOverflowPolicy::OutputNull;
    let mut arena = ScalarArena::new();
    for (source, target, expected) in [
        (
            DataType::Decimal128(38, 0),
            DataType::Decimal128(3, 0),
            true,
        ),
        (DataType::Decimal128(5, 3), DataType::Decimal128(4, 2), true),
        (
            DataType::Decimal128(9, 2),
            DataType::Decimal128(18, 2),
            false,
        ),
        (
            DataType::Decimal128(9, 2),
            DataType::Decimal128(9, 2),
            false,
        ),
        (DataType::Int32, DataType::Decimal128(10, 0), false),
    ] {
        let child = arena.intern(
            ScalarNode::ColumnRef(ColumnId(61)),
            novarocks_scalar_types::FunctionValueType::new(source.clone(), true),
        );
        let cast = arena.intern(
            ScalarNode::Cast {
                cast_mode: Some(novarocks_scalar_types::TrinoCastMode::Implicit),
                child,
                target: target.clone(),
                decimal_overflow_policy: OutputNull,
            },
            novarocks_scalar_types::FunctionValueType::new(target.clone(), true),
        );
        assert_eq!(
            arena.effects(cast).may_raise_data(),
            expected,
            "{source:?} -> {target:?}"
        );
    }
}
